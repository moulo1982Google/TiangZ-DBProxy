use super::*;
use std::sync::Mutex;
use tokio::{sync::Semaphore, time::advance};

type ObservedCalls = Arc<Mutex<Vec<(String, Duration)>>>;

struct DelayedSink {
    started: Arc<Semaphore>,
    calls: ObservedCalls,
    first_delay: Duration,
    next_delay: Duration,
}
#[async_trait]
impl EnqueueSink for DelayedSink {
    async fn write(
        &mut self,
        chunks: &[EnqueueJobChunk<'_>],
        deadline: Instant,
    ) -> Result<Vec<EnqueueItemStatus>, StorageError> {
        let total_entries: usize = chunks.iter().map(|c| c.entries.len()).sum();
        let first_member = chunks[0].entries[0].member.clone();
        let delay = {
            let mut calls = self.calls.lock().unwrap();
            let delay = if calls.is_empty() {
                self.first_delay
            } else {
                self.next_delay
            };
            calls.push((first_member, deadline - Instant::now()));
            delay
        };
        self.started.add_permits(1);
        tokio::time::sleep(delay).await;
        Ok(vec![EnqueueItemStatus::Accepted; total_entries])
    }
}
fn entry(name: &str) -> Vec<EnqueueEntry> {
    vec![EnqueueEntry {
        request_id: format!("req-{name}"),
        request_key: format!("req:{name}"),
        entry_key: name.into(),
        encoded: vec![1, b'r', 0],
        member: name.into(),
    }]
}
fn config(queue_ms: u64, total_ms: u64) -> EnqueueBatchConfig {
    let config = EnqueueBatchConfig {
        max_queue_wait: Duration::from_millis(queue_ms),
        total_timeout: Duration::from_millis(total_ms),
        durability: RedisDurabilityConfig {
            aof_ack_timeout: Duration::from_millis(5),
            response_timeout: Duration::from_millis(10),
        },
        ..Default::default()
    };
    config.validate().unwrap();
    config
}
fn setup(
    config: EnqueueBatchConfig,
    first_ms: u64,
    next_ms: u64,
) -> (EnqueueBatcher, Arc<Semaphore>, ObservedCalls) {
    let started = Arc::new(Semaphore::new(0));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let batcher = EnqueueBatcher::spawn(
        DelayedSink {
            started: started.clone(),
            calls: calls.clone(),
            first_delay: Duration::from_millis(first_ms),
            next_delay: Duration::from_millis(next_ms),
        },
        config,
    );
    (batcher, started, calls)
}
fn submit(
    batcher: &EnqueueBatcher,
    name: &'static str,
) -> tokio::task::JoinHandle<Result<(), StorageError>> {
    let batcher = batcher.clone();
    tokio::spawn(async move {
        batcher
            .submit(entry(name))
            .await?
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .map(|_| ())
    })
}
fn timeouts(batcher: &EnqueueBatcher, stage: &str) -> u64 {
    batcher
        .metrics
        .latency_snapshot()
        .iter()
        .find(|s| s.stage == stage)
        .unwrap()
        .timeouts
}

#[tokio::test(start_paused = true)]
async fn queued_time_consumes_the_original_write_budget() {
    let (batcher, started, calls) = setup(config(100, 120), 80, 100);
    let first = submit(&batcher, "first");
    started.acquire().await.unwrap().forget();
    advance(Duration::from_millis(40)).await;
    let accepted = Instant::now();
    let second = submit(&batcher, "second");
    tokio::task::yield_now().await;
    first.await.unwrap().unwrap();
    started.acquire().await.unwrap().forget();
    assert_eq!(calls.lock().unwrap()[1].1, Duration::from_millis(80));
    assert!(matches!(
        second.await.unwrap(),
        Err(StorageError::BacklogEnqueueFailed(_))
    ));
    assert!(accepted.elapsed() <= Duration::from_millis(121));
    tokio::task::yield_now().await;
    assert_eq!(timeouts(&batcher, "enqueue_total"), 1);
}

#[tokio::test(start_paused = true)]
async fn queue_expiry_returns_before_the_active_write_and_never_writes_later() {
    let (batcher, started, calls) = setup(config(30, 100), 80, 1);
    let first = submit(&batcher, "first");
    started.acquire().await.unwrap().forget();
    let queued = submit(&batcher, "expired");
    assert!(matches!(
        queued.await.unwrap(),
        Err(StorageError::BacklogEnqueueDeadlineExceeded { .. })
    ));
    assert!(!first.is_finished());
    first.await.unwrap().unwrap();
    batcher.submit(entry("fresh")).await.unwrap();
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.0.as_str())
            .collect::<Vec<_>>(),
        ["first", "fresh"]
    );
    assert_eq!(timeouts(&batcher, "enqueue_queue"), 1);
    assert_eq!(timeouts(&batcher, "enqueue_total"), 0);
}

#[tokio::test(start_paused = true)]
async fn stalled_batch_is_cancelled_and_next_batch_can_progress() {
    let (batcher, started, calls) = setup(config(30, 100), 200, 1);
    let first = submit(&batcher, "stalled");
    started.acquire().await.unwrap().forget();
    assert!(matches!(
        first.await.unwrap(),
        Err(StorageError::BacklogEnqueueFailed(_))
    ));
    batcher.submit(entry("after")).await.unwrap();
    assert_eq!(calls.lock().unwrap().len(), 2);
    assert_eq!(timeouts(&batcher, "enqueue_total"), 1);
    assert!(
        batcher
            .metrics
            .latency_snapshot()
            .iter()
            .all(|s| s.in_flight == 0)
    );
}

#[test]
fn invalid_enqueue_budgets_are_rejected_without_connecting() {
    for (queue, total) in [
        (0, 4500),
        (2000, 4000),
        (3000, 3000),
        (2000, 60001),
        (u64::MAX, 4500),
    ] {
        let config = EnqueueBatchConfig {
            max_queue_wait: Duration::from_millis(queue),
            total_timeout: Duration::from_millis(total),
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }
}

async fn connection_case(failure: crate::redis_durability_fixture::Failure) {
    use crate::redis_durability_fixture::{Fixture, Plan};
    let fixture = Fixture::start(Plan {
        write: b"EVALSHA",
        max_ack_ms: 3000,
        failure,
        first_write_delay: Duration::ZERO,
        second_ack_delay: Duration::ZERO,
    })
    .await;
    let metrics = Arc::new(StorageMetrics::default());
    let config = EnqueueBatchConfig {
        total_timeout: Duration::from_secs(6),
        durability: RedisDurabilityConfig {
            aof_ack_timeout: Duration::from_secs(3),
            response_timeout: Duration::from_secs(4),
        },
        ..Default::default()
    };
    let mut sink = RedisEnqueueSink::connect(&fixture.url, config, metrics.clone())
        .await
        .unwrap();
    let entries = entry("same-request");
    let chunks = [EnqueueJobChunk {
        atomic: false,
        entries: &entries,
    }];
    assert!(matches!(
        sink.write(&chunks, Instant::now()).await,
        Err(StorageError::RedisDurabilityDeadlineExceeded)
    ));
    assert!(
        fixture.observed.lock().unwrap().writes.is_empty(),
        "an expired call must not start Redis writes"
    );
    let first = timeout_at(
        Instant::now() + Duration::from_millis(100),
        sink.write(&chunks, Instant::now() + config.total_timeout),
    )
    .await;
    assert!(!matches!(first, Ok(Ok(_))));
    assert!(
        sink.connection.is_none(),
        "failed or cancelled connection must not be reused"
    );
    sink.write(&chunks, Instant::now() + config.total_timeout)
        .await
        .unwrap();
    assert_eq!(fixture.observed.lock().unwrap().writes, [0, 1]);
    assert_eq!(
        fixture.observed.lock().unwrap().ack_ms,
        [(0, 3000), (1, 3000)]
    );
    assert!(metrics.latency_snapshot().iter().all(|s| s.in_flight == 0));
    drop(sink);
    fixture.finish().await;
}

#[tokio::test]
async fn enqueue_rewrites_on_a_new_connection_after_unconfirmed_aof() {
    connection_case(crate::redis_durability_fixture::Failure::Unconfirmed).await;
}
#[tokio::test]
async fn enqueue_rewrites_on_a_new_connection_after_timeout() {
    connection_case(crate::redis_durability_fixture::Failure::Stall).await;
}
#[tokio::test]
async fn enqueue_rewrites_on_a_new_connection_after_disconnect() {
    connection_case(crate::redis_durability_fixture::Failure::Disconnect).await;
}

#[tokio::test]
async fn write_io_timeout_is_observed_without_claiming_an_aof_timeout() {
    use crate::redis_durability_fixture::{Failure, Fixture, Plan};
    let fixture = Fixture::start(Plan {
        write: b"EVALSHA",
        max_ack_ms: 100,
        failure: Failure::Unconfirmed,
        first_write_delay: Duration::from_millis(600),
        second_ack_delay: Duration::ZERO,
    })
    .await;
    let metrics = Arc::new(StorageMetrics::default());
    let config = EnqueueBatchConfig {
        max_queue_wait: Duration::from_millis(100),
        total_timeout: Duration::from_millis(1000),
        durability: RedisDurabilityConfig {
            aof_ack_timeout: Duration::from_millis(100),
            response_timeout: Duration::from_millis(400),
        },
        ..Default::default()
    };
    let mut sink = RedisEnqueueSink::connect(&fixture.url, config, metrics.clone())
        .await
        .unwrap();
    let entries = entry("same-request");
    let chunks = [EnqueueJobChunk {
        atomic: false,
        entries: &entries,
    }];
    assert!(
        sink.write(&chunks, Instant::now() + config.total_timeout)
            .await
            .is_err()
    );
    assert!(sink.connection.is_none());
    sink.write(&chunks, Instant::now() + config.total_timeout)
        .await
        .unwrap();
    let snapshots = metrics.latency_snapshot();
    assert_eq!(
        snapshots
            .iter()
            .find(|s| s.stage == "enqueue_write")
            .unwrap()
            .timeouts,
        1
    );
    assert_eq!(
        snapshots
            .iter()
            .find(|s| s.stage == "enqueue_aof")
            .unwrap()
            .timeouts,
        0
    );
    assert_eq!(fixture.observed.lock().unwrap().ack_ms, [(1, 100)]);
    drop(sink);
    fixture.finish().await;
}

#[tokio::test(start_paused = true)]
async fn queue_gauge_releases_on_timeout_and_unstarted_receiver_drop() {
    let (batcher, started, _) = setup(config(30, 100), 80, 1);
    let first = submit(&batcher, "first");
    started.acquire().await.unwrap().forget();
    let second = submit(&batcher, "queued");
    tokio::task::yield_now().await;
    let queue = || {
        batcher
            .metrics
            .latency_snapshot()
            .into_iter()
            .find(|s| s.stage == "enqueue_queue")
            .unwrap()
    };
    assert_eq!(queue().in_flight, 1);
    assert!(second.await.unwrap().is_err());
    assert_eq!(queue().in_flight, 0);
    first.await.unwrap().unwrap();
    let metrics = Arc::new(StorageMetrics::default());
    let (sender, receiver) = mpsc::channel(1);
    let state = Arc::new(EnqueueState::new(metrics.clone()));
    let (reply, _result) = oneshot::channel();
    sender
        .try_send(EnqueueJob {
            atomic: false,
            entries: entry("discarded"),
            state,
            reply,
        })
        .unwrap();
    drop(receiver);
    assert!(metrics.latency_snapshot().iter().all(|s| s.in_flight == 0));
}

#[cfg(test)]
mod enqueue_batcher_tests {
    use super::*;
    use std::sync::Mutex as StdMutex;
    use tokio::sync::Semaphore;
    use tokio::time::sleep;

    /// 可阻塞、可在指定批次失败的替身写入端。 / Gated sink double that can fail a chosen batch.
    #[derive(Clone)]
    struct FakeSink {
        batches: Arc<StdMutex<Vec<Vec<String>>>>,
        gate: Arc<Semaphore>,
        fail_batch: Option<usize>,
    }

    #[async_trait]
    impl EnqueueSink for FakeSink {
        async fn write(
            &mut self,
            chunks: &[EnqueueJobChunk<'_>],
            _deadline: Instant,
        ) -> Result<Vec<EnqueueItemStatus>, StorageError> {
            self.gate.acquire().await.expect("gate open").forget();
            let index = {
                let mut batches = self.batches.lock().unwrap();
                batches.push(
                    chunks
                        .iter()
                        .flat_map(|chunk| chunk.entries.iter().map(|entry| entry.member.clone()))
                        .collect(),
                );
                batches.len()
            };
            if self.fail_batch == Some(index) {
                return Err(StorageError::BacklogProtocol(
                    "injected write failure".to_string(),
                ));
            }
            let mut out = Vec::new();
            for chunk in chunks {
                let any_conflict = chunk
                    .entries
                    .iter()
                    .any(|entry| entry.request_id.starts_with("conflict-"));
                for entry in chunk.entries {
                    if entry.request_id.starts_with("conflict-") {
                        out.push(EnqueueItemStatus::Conflict);
                    } else if chunk.atomic && chunk.entries.len() > 1 && any_conflict {
                        out.push(EnqueueItemStatus::AbortedBySiblingConflict);
                    } else {
                        out.push(EnqueueItemStatus::Accepted);
                    }
                }
            }
            Ok(out)
        }
    }

    fn sink(fail_batch: Option<usize>) -> FakeSink {
        FakeSink {
            batches: Arc::default(),
            gate: Arc::new(Semaphore::new(0)),
            fail_batch,
        }
    }

    fn entry(name: &str) -> Vec<EnqueueEntry> {
        vec![EnqueueEntry {
            request_id: format!("req-{name}"),
            request_key: format!("req:{name}"),
            entry_key: format!("entry:{name}"),
            encoded: name.as_bytes().to_vec(),
            member: name.to_string(),
        }]
    }

    fn config(queue_capacity: usize, max_queue_wait_ms: u64) -> EnqueueBatchConfig {
        EnqueueBatchConfig {
            queue_capacity,
            max_batch_records: 512,
            max_queue_wait: Duration::from_millis(max_queue_wait_ms),
            ack: EnqueueAck::Aof,
            total_timeout: Duration::from_millis(max_queue_wait_ms + 5_000),
            ..EnqueueBatchConfig::default()
        }
    }

    fn batches(sink: &FakeSink) -> Vec<Vec<String>> {
        sink.batches.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn requests_arriving_during_a_write_share_the_next_write() {
        let sink = sink(None);
        let batcher = EnqueueBatcher::spawn(sink.clone(), config(4096, 10_000));
        let first = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("first")).await }
        });
        sleep(Duration::from_millis(50)).await;
        let waiting: Vec<_> = (0..50)
            .map(|i| {
                let batcher = batcher.clone();
                tokio::spawn(async move { batcher.submit(entry(&format!("p{i}"))).await })
            })
            .collect();
        sleep(Duration::from_millis(50)).await;
        sink.gate.add_permits(10);
        first.await.unwrap().unwrap();
        for handle in waiting {
            handle.await.unwrap().unwrap();
        }
        let written = batches(&sink);
        // 第一次写入期间到达的50个请求只用一次写入和一次AOF确认。 / The 50 requests that arrived during the first write use one write and one AOF wait.
        assert_eq!(written.len(), 2);
        assert_eq!(written[0], vec!["first"]);
        assert_eq!(written[1].len(), 50);
    }

    #[tokio::test]
    async fn expired_requests_are_rejected_without_being_written() {
        let sink = sink(None);
        let batcher = EnqueueBatcher::spawn(sink.clone(), config(4096, 50));
        let first = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("first")).await }
        });
        sleep(Duration::from_millis(30)).await;
        let stale: Vec<_> = (0..3)
            .map(|i| {
                let batcher = batcher.clone();
                tokio::spawn(async move { batcher.submit(entry(&format!("stale{i}"))).await })
            })
            .collect();
        sleep(Duration::from_millis(150)).await;
        sink.gate.add_permits(10);
        first.await.unwrap().unwrap();
        for handle in stale {
            assert!(matches!(
                handle.await.unwrap(),
                Err(StorageError::BacklogEnqueueDeadlineExceeded { .. })
            ));
        }
        batcher.submit(entry("fresh")).await.unwrap();
        assert_eq!(
            batches(&sink),
            vec![vec!["first".to_string()], vec!["fresh".to_string()]]
        );
    }

    #[tokio::test]
    async fn a_full_queue_rejects_immediately_instead_of_waiting() {
        let sink = sink(None);
        let batcher = EnqueueBatcher::spawn(sink.clone(), config(1, 10_000));
        let first = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("first")).await }
        });
        sleep(Duration::from_millis(30)).await;
        let queued = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("queued")).await }
        });
        sleep(Duration::from_millis(30)).await;
        let rejected = tokio::time::timeout(
            Duration::from_millis(200),
            batcher.submit(entry("rejected")),
        )
        .await
        .expect("overload must not wait");
        assert!(matches!(
            rejected,
            Err(StorageError::BacklogEnqueueOverloaded { capacity: 1 })
        ));
        sink.gate.add_permits(10);
        first.await.unwrap().unwrap();
        queued.await.unwrap().unwrap();
        assert!(
            !batches(&sink)
                .iter()
                .flatten()
                .any(|member| member == "rejected")
        );
    }

    #[tokio::test]
    async fn a_failed_write_fails_its_whole_batch_and_later_batches_continue() {
        let sink = sink(Some(2));
        let batcher = EnqueueBatcher::spawn(sink.clone(), config(4096, 10_000));
        let first = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("first")).await }
        });
        sleep(Duration::from_millis(30)).await;
        let failing: Vec<_> = ["b", "c"]
            .iter()
            .map(|name| {
                let batcher = batcher.clone();
                let name = name.to_string();
                tokio::spawn(async move { batcher.submit(entry(&name)).await })
            })
            .collect();
        sleep(Duration::from_millis(30)).await;
        sink.gate.add_permits(10);
        first.await.unwrap().unwrap();
        for handle in failing {
            match handle.await.unwrap() {
                Err(StorageError::BacklogEnqueueFailed(message)) => {
                    assert!(message.contains("injected write failure"))
                }
                other => panic!("expected shared batch failure, got {other:?}"),
            }
        }
        batcher.submit(entry("after")).await.unwrap();
        assert_eq!(batches(&sink).len(), 3);
    }

    #[tokio::test]
    async fn abandoned_requests_are_not_written() {
        let sink = sink(None);
        let batcher = EnqueueBatcher::spawn(sink.clone(), config(4096, 10_000));
        let first = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("first")).await }
        });
        sleep(Duration::from_millis(30)).await;
        let abandoned = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("abandoned")).await }
        });
        sleep(Duration::from_millis(30)).await;
        abandoned.abort();
        let kept = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("kept")).await }
        });
        sleep(Duration::from_millis(30)).await;
        sink.gate.add_permits(10);
        first.await.unwrap().unwrap();
        kept.await.unwrap().unwrap();
        assert_eq!(
            batches(&sink),
            vec![vec!["first".to_string()], vec!["kept".to_string()]]
        );
    }

    #[tokio::test]
    async fn zero_limits_are_rejected_before_connecting() {
        let invalid = EnqueueBatchConfig {
            queue_capacity: 0,
            ..EnqueueBatchConfig::default()
        };
        assert!(matches!(
            RedisSnapshotBacklog::connect_with_config("redis://127.0.0.1:1/0", invalid).await,
            Err(StorageError::BacklogProtocol(_))
        ));
    }

    #[tokio::test]
    async fn idempotency_conflict_in_shared_group_commit_only_rejects_conflicting_caller() {
        let sink = sink(None);
        let batcher = EnqueueBatcher::spawn(sink.clone(), config(4096, 10_000));
        let blocker = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("blocker")).await }
        });
        sleep(Duration::from_millis(30)).await;
        let ok_caller = tokio::spawn({
            let batcher = batcher.clone();
            async move { batcher.submit(entry("independent-ok")).await }
        });
        let conflict_caller = tokio::spawn({
            let batcher = batcher.clone();
            async move {
                let mut bad = entry("bad");
                bad[0].request_id = "conflict-reused-id".to_string();
                batcher.submit(bad).await
            }
        });
        sleep(Duration::from_millis(30)).await;
        sink.gate.add_permits(10);
        blocker.await.unwrap().unwrap();
        let ok_outcomes = ok_caller.await.unwrap().unwrap();
        assert!(ok_outcomes.into_iter().all(|r| r.is_ok()));
        let conflict_outcomes = conflict_caller.await.unwrap().unwrap();
        assert!(matches!(
            conflict_outcomes.as_slice(),
            [Err(StorageError::Core(StoreError::IdempotencyConflict {
                request_id
            }))] if request_id == "conflict-reused-id"
        ));
    }
}

#[cfg(test)]
mod stateful_backlog_resp_tests {
    use super::*;
    use crate::backlog::SnapshotBacklogAck;
    use std::collections::{BTreeMap, HashMap, VecDeque};
    use std::sync::Mutex as StdMutex;
    use std::time::{Duration, UNIX_EPOCH};
    use tiangz_dbproxy_core::{RecordKey, SnapshotWrite};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::task::JoinSet;

    /// Faithful in-memory RESP emulator for the backlog Lua scripts + WAITAOF client offsets + -OOM faults.
    #[derive(Default)]
    struct MockRedisState {
        strings: HashMap<String, Vec<u8>>,
        hashes: HashMap<String, HashMap<String, Vec<u8>>>,
        lists: HashMap<String, VecDeque<Vec<u8>>>,
        zsets: HashMap<String, BTreeMap<String, i64>>,
        clock_us: i64,
        write_offset: u64,
        fsynced_offset: u64,
        drop_first_waitaof: bool,
        dropped_once: bool,
        fail_next_entry_set_oom: bool,
        fail_next_claim_lease_oom: bool,
        fail_next_reclaim_zadd_oom: bool,
        fail_next_release_zadd_oom: bool,
        fail_next_quarantine_hset_oom: bool,
        fail_next_quarantine_meta_oom: bool,
        max_seed_eval_bytes: usize,
        waitaof_checks: Vec<(usize, u64, u64)>,
    }

    fn parse_entry_mock(raw: &[u8]) -> Option<(String, String, String)> {
        let (seq_text, body) = if let Some(rest) = raw.strip_prefix(b"\0Q1:") {
            let sep = rest.iter().position(|b| *b == b':')?;
            if sep == 0 {
                return None;
            }
            let seq = std::str::from_utf8(&rest[..sep]).ok()?;
            if !seq.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            (seq.to_string(), &rest[sep + 1..])
        } else {
            ("0".to_string(), raw)
        };
        if body.len() < 2 {
            return None;
        }
        let (id_len, id_pos) = match body[0] {
            0 => return None,
            b @ 1..=250 => (usize::from(b), 1_usize),
            251 => {
                if body.len() < 4 {
                    return None;
                }
                (usize::from(u16::from_le_bytes([body[1], body[2]])), 3_usize)
            }
            252 => {
                if body.len() < 6 {
                    return None;
                }
                (
                    u32::from_le_bytes([body[1], body[2], body[3], body[4]]) as usize,
                    5_usize,
                )
            }
            _ => return None,
        };
        if id_len == 0 || id_pos + id_len > body.len() {
            return None;
        }
        let req_id = std::str::from_utf8(&body[id_pos..id_pos + id_len])
            .ok()?
            .to_string();
        let digest = crate::backlog::sha1_hex(&body[id_pos + id_len..]);
        Some((req_id, digest, seq_text))
    }

    fn parse_marker_mock(raw: &[u8]) -> Option<(char, String, String)> {
        let text = std::str::from_utf8(raw).ok()?;
        if text.len() < 44 || text.as_bytes()[42] != b':' {
            return None;
        }
        let state = match &text[..2] {
            "C:" => 'C',
            "P:" => 'P',
            _ => return None,
        };
        let seq = &text[43..];
        if !seq.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        Some((state, text[2..42].to_string(), seq.to_string()))
    }

    impl MockRedisState {
        fn zrange_members(&self, key: &str, limit: usize) -> Vec<String> {
            let Some(map) = self.zsets.get(key) else {
                return Vec::new();
            };
            let mut items: Vec<(i64, String)> = map.iter().map(|(m, &s)| (s, m.clone())).collect();
            items.sort_by(|(sa, ma), (sb, mb)| sa.cmp(sb).then_with(|| ma.cmp(mb)));
            items.into_iter().take(limit).map(|(_, m)| m).collect()
        }

        fn backfill_marker(&mut self, raw: &[u8], req_prefix: &str) {
            if let Some((req_id, fp, seq_text)) = parse_entry_mock(raw) {
                let rk = format!("{req_prefix}{}:{req_id}", req_id.len());
                self.strings
                    .entry(rk)
                    .or_insert_with(|| format!("C:{fp}:{seq_text}").into_bytes());
            }
        }
    }

    async fn start_stateful_redis(
        drop_first_waitaof: bool,
    ) -> (String, Arc<StdMutex<MockRedisState>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}/", listener.local_addr().unwrap());
        let state = Arc::new(StdMutex::new(MockRedisState {
            clock_us: 1_700_000_000_000_000,
            drop_first_waitaof,
            ..Default::default()
        }));
        let shared = Arc::clone(&state);
        tokio::spawn(async move {
            let mut clients = JoinSet::new();
            let mut conn_id = 0usize;
            while let Ok((socket, _)) = listener.accept().await {
                let id = conn_id;
                conn_id += 1;
                let state = Arc::clone(&shared);
                clients.spawn(async move {
                    let (reader, mut writer) = socket.into_split();
                    let mut reader = BufReader::new(reader);
                    let mut client_woff = 0u64;
                    loop {
                        let mut line = String::new();
                        match reader.read_line(&mut line).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {}
                        }
                        let Some(count_str) = line.trim().strip_prefix('*') else {
                            break;
                        };
                        let count: usize = count_str.parse().unwrap();
                        let mut args = Vec::with_capacity(count);
                        for _ in 0..count {
                            line.clear();
                            reader.read_line(&mut line).await.unwrap();
                            let size: usize =
                                line.trim().strip_prefix('$').unwrap().parse().unwrap();
                            let mut buf = vec![0u8; size + 2];
                            reader.read_exact(&mut buf).await.unwrap();
                            buf.truncate(size);
                            args.push(buf);
                        }
                        let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
                        let mut disconnect_now = false;
                        let reply = {
                            let mut st = state.lock().unwrap();
                            match cmd.as_str() {
                                "EVAL" | "EVALSHA" => {
                                    let numkeys: usize =
                                        std::str::from_utf8(&args[2]).unwrap().parse().unwrap();
                                    let keys: Vec<String> = args[3..3 + numkeys]
                                        .iter()
                                        .map(|k| String::from_utf8(k.clone()).unwrap())
                                        .collect();
                                    let argv = &args[3 + numkeys..];
                                    if numkeys == 2 && keys[1].ends_with("fence-sequence") {
                                        // ENQUEUE_BATCH_SCRIPT
                                        let score: i64 =
                                            std::str::from_utf8(&argv[0]).unwrap().parse().unwrap();
                                        let _retention: i64 =
                                            std::str::from_utf8(&argv[1]).unwrap().parse().unwrap();
                                        let req_prefix =
                                            std::str::from_utf8(&argv[2]).unwrap().to_string();
                                        st.clock_us += 10;
                                        let now = st.clock_us;
                                        let mut seq: i64 = st
                                            .strings
                                            .get(&keys[1])
                                            .and_then(|b| std::str::from_utf8(b).ok())
                                            .and_then(|s| s.parse().ok())
                                            .unwrap_or(0);
                                        let mut outcomes = Vec::new();
                                        let mut oom_abort = false;
                                        let mut idx = 3;
                                        while idx < argv.len() && !oom_abort {
                                            let atomic = argv[idx] == b"1";
                                            let chunk_len: usize = std::str::from_utf8(&argv[idx + 1])
                                                .unwrap()
                                                .parse()
                                                .unwrap();
                                            let chunk_base = idx + 2;
                                            idx = chunk_base + chunk_len * 4;

                                            let mut chunk_aborted = false;
                                            let mut item_conflicts = vec![false; chunk_len];
                                            if atomic && chunk_len > 1 {
                                                let mut displaced_fp: HashMap<String, String> = HashMap::new();
                                                for i in 0..chunk_len {
                                                    let base = chunk_base + i * 4;
                                                    let entry_key = String::from_utf8(argv[base].clone()).unwrap();
                                                    if let Some((prev_id, prev_fp, _)) = st.strings.get(&entry_key).and_then(|v| parse_entry_mock(v)) {
                                                        let prev_rk = format!("{req_prefix}{}:{prev_id}", prev_id.len());
                                                        displaced_fp.entry(prev_rk).or_insert(prev_fp);
                                                    }
                                                }
                                                let mut seen_fp: HashMap<String, String> = HashMap::new();
                                                for (i, slot) in item_conflicts.iter_mut().enumerate() {
                                                    let base = chunk_base + i * 4;
                                                    let entry_key = String::from_utf8(argv[base].clone()).unwrap();
                                                    let encoded = &argv[base + 1];
                                                    let req_key = String::from_utf8(argv[base + 3].clone()).unwrap();
                                                    let (_, fp, _) = parse_entry_mock(encoded).unwrap();
                                                    let conflict = if let Some(prev_seen) = seen_fp.get(&req_key) {
                                                        prev_seen != &fp
                                                    } else if let Some((_, saved_fp, _)) = st.strings.get(&req_key).and_then(|v| parse_marker_mock(v)) {
                                                        saved_fp != fp
                                                    } else if let Some(disp_fp) = displaced_fp.get(&req_key) {
                                                        disp_fp != &fp
                                                    } else if let Some((prev_id, prev_fp, _)) = st.strings.get(&entry_key).and_then(|v| parse_entry_mock(v)) {
                                                        let prev_rk = format!("{req_prefix}{}:{prev_id}", prev_id.len());
                                                        if prev_rk == req_key {
                                                            prev_fp != fp
                                                        } else {
                                                            seen_fp.insert(req_key, fp);
                                                            false
                                                        }
                                                    } else {
                                                        seen_fp.insert(req_key, fp);
                                                        false
                                                    };
                                                    *slot = conflict;
                                                    if conflict {
                                                        chunk_aborted = true;
                                                    }
                                                }
                                            }
                                            if chunk_aborted {
                                                for conflict in item_conflicts {
                                                    outcomes.push(if conflict { 0i64 } else { -1i64 });
                                                }
                                                continue;
                                            }

                                            for i in 0..chunk_len {
                                                let base = chunk_base + i * 4;
                                                let entry_key =
                                                    String::from_utf8(argv[base].clone()).unwrap();
                                                let encoded = &argv[base + 1];
                                                let member =
                                                    String::from_utf8(argv[base + 2].clone())
                                                        .unwrap();
                                                let req_key =
                                                    String::from_utf8(argv[base + 3].clone())
                                                        .unwrap();
                                                let (_, fp, _) = parse_entry_mock(encoded).unwrap();
                                                if let Some((m_state, saved_fp, orig_seq_text)) = st
                                                    .strings
                                                    .get(&req_key)
                                                    .cloned()
                                                    .and_then(|v| parse_marker_mock(&v))
                                                {
                                                    if saved_fp != fp {
                                                        outcomes.push(0i64);
                                                    } else if m_state == 'C' {
                                                        let cur =
                                                            st.strings.get(&req_key).unwrap().clone();
                                                        st.strings.insert(req_key, cur);
                                                        st.write_offset += 1;
                                                        client_woff = st.write_offset;
                                                        outcomes.push(1i64);
                                                    } else {
                                                        let orig_seq: i64 =
                                                            orig_seq_text.parse().unwrap();
                                                        if orig_seq > seq {
                                                            seq = orig_seq;
                                                            st.strings.insert(
                                                                keys[1].clone(),
                                                                orig_seq_text.as_bytes().to_vec(),
                                                            );
                                                        }
                                                        let mut superseded = false;
                                                        if let Some(prev) =
                                                            st.strings.get(&entry_key).cloned()
                                                            && let Some((prev_id, prev_fp, prev_seq_t)) =
                                                                parse_entry_mock(&prev)
                                                        {
                                                            let prev_seq: i64 =
                                                                prev_seq_t.parse().unwrap_or(0);
                                                            if prev_seq > orig_seq {
                                                                superseded = true;
                                                            } else {
                                                                let prev_rk = format!(
                                                                    "{req_prefix}{}:{prev_id}",
                                                                    prev_id.len()
                                                                );
                                                                if prev_rk != req_key
                                                                    && !st.strings.contains_key(&prev_rk)
                                                                {
                                                                    st.zsets
                                                                        .entry(keys[0].clone())
                                                                        .or_default()
                                                                        .entry(member.clone())
                                                                        .or_insert(score);
                                                                    st.strings.insert(
                                                                        prev_rk,
                                                                        format!(
                                                                            "C:{prev_fp}:{prev_seq_t}"
                                                                        )
                                                                        .into_bytes(),
                                                                    );
                                                                }
                                                            }
                                                        }
                                                        if !superseded {
                                                            let mut entry_val = format!(
                                                                "\0Q1:{orig_seq_text}:"
                                                            )
                                                            .into_bytes();
                                                            entry_val.extend_from_slice(encoded);
                                                            st.strings.insert(entry_key, entry_val);
                                                            st.zsets
                                                                .entry(keys[0].clone())
                                                                .or_default()
                                                                .entry(member)
                                                                .or_insert(score);
                                                        }
                                                        st.strings.insert(
                                                            req_key,
                                                            format!("C:{fp}:{orig_seq_text}")
                                                                .into_bytes(),
                                                        );
                                                        st.write_offset += 1;
                                                        client_woff = st.write_offset;
                                                        outcomes.push(1i64);
                                                    }
                                                } else {
                                                    let prev_parsed = st
                                                        .strings
                                                        .get(&entry_key)
                                                        .and_then(|p| parse_entry_mock(p));
                                                    let prev_rk = prev_parsed.as_ref().map(
                                                        |(pid, _, _)| {
                                                            format!(
                                                                "{req_prefix}{}:{pid}",
                                                                pid.len()
                                                            )
                                                        },
                                                    );
                                                    if prev_rk.as_deref() == Some(req_key.as_str())
                                                    {
                                                        let (_, prev_fp, prev_seq_t) =
                                                            prev_parsed.unwrap();
                                                        if prev_fp != fp {
                                                            outcomes.push(0i64);
                                                        } else {
                                                            st.zsets
                                                                .entry(keys[0].clone())
                                                                .or_default()
                                                                .entry(member)
                                                                .or_insert(score);
                                                            st.strings.insert(
                                                                req_key,
                                                                format!(
                                                                    "C:{prev_fp}:{prev_seq_t}"
                                                                )
                                                                .into_bytes(),
                                                            );
                                                            st.write_offset += 1;
                                                            client_woff = st.write_offset;
                                                            outcomes.push(1i64);
                                                        }
                                                    } else {
                                                        if let (Some(prk), Some((_, pfp, pseq))) =
                                                            (prev_rk, prev_parsed)
                                                            && !st.strings.contains_key(&prk)
                                                        {
                                                            st.zsets
                                                                .entry(keys[0].clone())
                                                                .or_default()
                                                                .entry(member.clone())
                                                                .or_insert(score);
                                                            st.strings.insert(
                                                                prk,
                                                                format!("C:{pfp}:{pseq}")
                                                                    .into_bytes(),
                                                            );
                                                        }
                                                        if now > seq {
                                                            seq = now;
                                                        } else {
                                                            seq += 1;
                                                        }
                                                        let seq_text = seq.to_string();
                                                        st.strings.insert(
                                                            keys[1].clone(),
                                                            seq_text.as_bytes().to_vec(),
                                                        );
                                                        st.strings.insert(
                                                            req_key.clone(),
                                                            format!("P:{fp}:{seq_text}")
                                                                .into_bytes(),
                                                        );
                                                        st.write_offset += 1;
                                                        client_woff = st.write_offset;
                                                        // Simulate Redis -OOM mid-script right after KEYS[2] + P: marker!
                                                        if st.fail_next_entry_set_oom {
                                                            st.fail_next_entry_set_oom = false;
                                                            oom_abort = true;
                                                            break;
                                                        }
                                                        let mut entry_val =
                                                            format!("\0Q1:{seq_text}:")
                                                                .into_bytes();
                                                        entry_val.extend_from_slice(encoded);
                                                        st.strings.insert(entry_key, entry_val);
                                                        st.zsets
                                                            .entry(keys[0].clone())
                                                            .or_default()
                                                            .entry(member)
                                                            .or_insert(score);
                                                        st.strings.insert(
                                                            req_key,
                                                            format!("C:{fp}:{seq_text}")
                                                                .into_bytes(),
                                                        );
                                                        st.write_offset += 1;
                                                        client_woff = st.write_offset;
                                                        outcomes.push(1i64);
                                                    }
                                                }
                                            }
                                        }
                                        if oom_abort {
                                            b"-OOM command not allowed when used memory > 'maxmemory'.\r\n"
                                                .to_vec()
                                        } else {
                                            let mut resp =
                                                format!("*{}\r\n", outcomes.len()).into_bytes();
                                            for o in outcomes {
                                                resp.extend_from_slice(
                                                    format!(":{o}\r\n").as_bytes(),
                                                );
                                            }
                                            resp
                                        }
                                    } else if numkeys == 0 && argv.len() >= 3 && argv.len() % 3 == 0 {
                                        // SEED_IDEMPOTENCY_SCRIPT: (request_key, fp_40hex, ttl_ms)
                                        let eval_arg_bytes: usize =
                                            argv.iter().map(Vec::len).sum();
                                        st.max_seed_eval_bytes =
                                            st.max_seed_eval_bytes.max(eval_arg_bytes);
                                        let mut seeded = 0i64;
                                        for i in (0..argv.len()).step_by(3) {
                                            let req_key =
                                                String::from_utf8(argv[i].clone()).unwrap();
                                            let fp =
                                                String::from_utf8(argv[i + 1].clone()).unwrap();
                                            let ttl_ms: i64 = std::str::from_utf8(&argv[i + 2])
                                                .unwrap()
                                                .parse()
                                                .unwrap_or(0);
                                            if ttl_ms > 0
                                                && fp.len() == 40
                                                && !st.strings.contains_key(&req_key)
                                            {
                                                st.strings.insert(
                                                    req_key,
                                                    format!("C:{fp}:0").into_bytes(),
                                                );
                                                seeded += 1;
                                            }
                                        }
                                        format!(":{seeded}\r\n").into_bytes()
                                    } else if numkeys == 4 && keys[3].ends_with("lease-sequence") {
                                        // CLAIM_MULTI_SCRIPT / CLAIM_SCRIPT:
                                        // 1) Expired-lease reclaim: ZADD pending NX BEFORE ZREM processing / HDEL leases.
                                        // 2) Claim: ZRANGE + markers/lease BEFORE ZREM pending.
                                        let lease_ms: i64 =
                                            std::str::from_utf8(&argv[0]).unwrap().parse().unwrap();
                                        let now_ms = st.clock_us / 1000;
                                        let deadline_ms = now_ms + lease_ms;
                                        let entry_prefix =
                                            std::str::from_utf8(&argv[1]).unwrap().to_string();
                                        let reclaim_limit: usize =
                                            std::str::from_utf8(&argv[2]).unwrap().parse().unwrap();
                                        let (claim_limit, scan_limit, req_prefix) = if argv.len() >= 6 {
                                            let cl: usize = std::str::from_utf8(&argv[3])
                                                .unwrap()
                                                .parse()
                                                .unwrap();
                                            (
                                                cl,
                                                reclaim_limit + cl,
                                                std::str::from_utf8(&argv[4]).unwrap().to_string(),
                                            )
                                        } else {
                                            (
                                                1usize,
                                                reclaim_limit,
                                                std::str::from_utf8(&argv[3]).unwrap().to_string(),
                                            )
                                        };
                                        let mut oom_abort = false;
                                        let expired: Vec<String> = st
                                            .zsets
                                            .get(&keys[1])
                                            .map(|z| {
                                                let mut items: Vec<(i64, String)> = z
                                                    .iter()
                                                    .filter(|(_, score)| **score <= now_ms)
                                                    .map(|(m, &s)| (s, m.clone()))
                                                    .collect();
                                                items.sort_by(|(sa, ma), (sb, mb)| {
                                                    sa.cmp(sb).then_with(|| ma.cmp(mb))
                                                });
                                                items
                                                    .into_iter()
                                                    .take(reclaim_limit)
                                                    .map(|(_, m)| m)
                                                    .collect()
                                            })
                                            .unwrap_or_default();
                                        for member in expired {
                                            if st
                                                .strings
                                                .contains_key(&format!("{entry_prefix}{member}"))
                                            {
                                                if st.fail_next_reclaim_zadd_oom {
                                                    st.fail_next_reclaim_zadd_oom = false;
                                                    oom_abort = true;
                                                    break;
                                                }
                                                st.zsets
                                                    .entry(keys[0].clone())
                                                    .or_default()
                                                    .entry(member.clone())
                                                    .or_insert(now_ms);
                                            }
                                            if let Some(z) = st.zsets.get_mut(&keys[1]) {
                                                z.remove(&member);
                                            }
                                            if let Some(h) = st.hashes.get_mut(&keys[2]) {
                                                h.remove(&member);
                                            }
                                        }
                                        let candidates = if oom_abort {
                                            Vec::new()
                                        } else {
                                            st.zrange_members(&keys[0], scan_limit)
                                        };
                                        let mut tuples: Vec<Vec<u8>> = Vec::new();
                                        for member in candidates {
                                            if tuples.len() / 3 >= claim_limit {
                                                break;
                                            }
                                            let in_proc = st
                                                .zsets
                                                .get(&keys[1])
                                                .is_some_and(|z| z.contains_key(&member));
                                            let payload = st
                                                .strings
                                                .get(&format!("{entry_prefix}{member}"))
                                                .cloned();
                                            if payload.is_none() || in_proc {
                                                if let Some(z) = st.zsets.get_mut(&keys[0]) {
                                                    z.remove(&member);
                                                }
                                            } else if let Some(payload) = payload {
                                                st.backfill_marker(&payload, &req_prefix);
                                                if st.fail_next_claim_lease_oom {
                                                    st.fail_next_claim_lease_oom = false;
                                                    oom_abort = true;
                                                    break;
                                                }
                                                let next_lease = st
                                                    .strings
                                                    .get(&keys[3])
                                                    .and_then(|b| std::str::from_utf8(b).ok())
                                                    .and_then(|s| s.parse::<u64>().ok())
                                                    .unwrap_or(0)
                                                    + 1;
                                                st.strings.insert(
                                                    keys[3].clone(),
                                                    next_lease.to_string().into_bytes(),
                                                );
                                                st.zsets
                                                    .entry(keys[1].clone())
                                                    .or_default()
                                                    .insert(member.clone(), deadline_ms);
                                                st.hashes
                                                    .entry(keys[2].clone())
                                                    .or_default()
                                                    .insert(
                                                        member.clone(),
                                                        next_lease.to_string().into_bytes(),
                                                    );
                                                if let Some(z) = st.zsets.get_mut(&keys[0]) {
                                                    z.remove(&member);
                                                }
                                                tuples.push(member.into_bytes());
                                                tuples.push(next_lease.to_string().into_bytes());
                                                tuples.push(payload);
                                            }
                                        }
                                        if oom_abort {
                                            b"-OOM command not allowed when used memory > 'maxmemory'.\r\n"
                                                .to_vec()
                                        } else {
                                            let mut resp =
                                                format!("*{}\r\n", tuples.len()).into_bytes();
                                            for item in tuples {
                                                resp.extend_from_slice(
                                                    format!("${}\r\n", item.len()).as_bytes(),
                                                );
                                                resp.extend_from_slice(&item);
                                                resp.extend_from_slice(b"\r\n");
                                            }
                                            resp
                                        }
                                    } else if numkeys == 7
                                        && keys[5].ends_with("quarantine-sequence")
                                    {
                                        // QUARANTINE_MULTI_SCRIPT
                                        let entry_prefix =
                                            std::str::from_utf8(&argv[0]).unwrap().to_string();
                                        let now: i64 =
                                            std::str::from_utf8(&argv[1]).unwrap().parse().unwrap();
                                        let max_entries: usize =
                                            std::str::from_utf8(&argv[2]).unwrap().parse().unwrap();
                                        let mut out = Vec::new();
                                        let mut evicted_count = 0i64;
                                        let mut oom_abort = false;
                                        let mut idx = 3;
                                        while idx < argv.len() {
                                            let lease = &argv[idx];
                                            let lease_str =
                                                String::from_utf8(lease.clone()).unwrap();
                                            let member =
                                                String::from_utf8(argv[idx + 1].clone()).unwrap();
                                            let encoded = &argv[idx + 2];
                                            let meta = &argv[idx + 3];
                                            let matches_lease = st
                                                .hashes
                                                .get(&keys[1])
                                                .and_then(|h| h.get(&member))
                                                .is_some_and(|cur| cur == lease);
                                            if !matches_lease {
                                                out.push(0i64);
                                            } else {
                                                if max_entries > 0 {
                                                    let qid = format!("{member}:{lease_str}");
                                                    if let Some(list) = st.lists.get_mut(&keys[6]) {
                                                        list.retain(|item| item != qid.as_bytes());
                                                    }
                                                    while st
                                                        .lists
                                                        .get(&keys[6])
                                                        .map_or(0, VecDeque::len)
                                                        >= max_entries
                                                    {
                                                        if let Some(evicted) = st
                                                            .lists
                                                            .get_mut(&keys[6])
                                                            .and_then(VecDeque::pop_front)
                                                        {
                                                            let qid_str =
                                                                String::from_utf8(evicted).unwrap();
                                                            if let Some(h) =
                                                                st.hashes.get_mut(&keys[3])
                                                            {
                                                                h.remove(&qid_str);
                                                            }
                                                            if let Some(h) =
                                                                st.hashes.get_mut(&keys[4])
                                                            {
                                                                h.remove(&qid_str);
                                                            }
                                                            evicted_count += 1;
                                                        }
                                                    }
                                                    if st.fail_next_quarantine_hset_oom {
                                                        st.fail_next_quarantine_hset_oom = false;
                                                        oom_abort = true;
                                                        break;
                                                    }
                                                    st.lists
                                                        .entry(keys[6].clone())
                                                        .or_default()
                                                        .push_back(qid.clone().into_bytes());
                                                    st.hashes
                                                        .entry(keys[3].clone())
                                                        .or_default()
                                                        .insert(qid.clone(), encoded.clone());
                                                    if st.fail_next_quarantine_meta_oom {
                                                        st.fail_next_quarantine_meta_oom = false;
                                                        oom_abort = true;
                                                        break;
                                                    }
                                                    st.hashes
                                                        .entry(keys[4].clone())
                                                        .or_default()
                                                        .insert(qid, meta.clone());
                                                }
                                                let full_key = format!("{entry_prefix}{member}");
                                                match st.strings.get(&full_key) {
                                                    None => {
                                                        if let Some(h) = st.hashes.get_mut(&keys[1]) {
                                                            h.remove(&member);
                                                        }
                                                        if let Some(z) = st.zsets.get_mut(&keys[0]) {
                                                            z.remove(&member);
                                                        }
                                                        if let Some(z) = st.zsets.get_mut(&keys[2])
                                                        {
                                                            z.remove(&member);
                                                        }
                                                        out.push(1);
                                                    }
                                                    Some(cur) if cur == encoded => {
                                                        st.strings.remove(&full_key);
                                                        if let Some(h) = st.hashes.get_mut(&keys[1]) {
                                                            h.remove(&member);
                                                        }
                                                        if let Some(z) = st.zsets.get_mut(&keys[0]) {
                                                            z.remove(&member);
                                                        }
                                                        if let Some(z) = st.zsets.get_mut(&keys[2])
                                                        {
                                                            z.remove(&member);
                                                        }
                                                        out.push(1);
                                                    }
                                                    Some(_) => {
                                                        st.zsets
                                                            .entry(keys[2].clone())
                                                            .or_default()
                                                            .entry(member.clone())
                                                            .or_insert(now);
                                                        if let Some(h) = st.hashes.get_mut(&keys[1]) {
                                                            h.remove(&member);
                                                        }
                                                        if let Some(z) = st.zsets.get_mut(&keys[0]) {
                                                            z.remove(&member);
                                                        }
                                                        out.push(2);
                                                    }
                                                }
                                            }
                                            idx += 4;
                                        }
                                        if oom_abort {
                                            b"-OOM command not allowed when used memory > 'maxmemory'.\r\n"
                                                .to_vec()
                                        } else {
                                            out.push(evicted_count);
                                            let mut resp =
                                                format!("*{}\r\n", out.len()).into_bytes();
                                            for v in out {
                                                resp.extend_from_slice(
                                                    format!(":{v}\r\n").as_bytes(),
                                                );
                                            }
                                            resp
                                        }
                                    } else if numkeys == 3 && keys[1].ends_with("leases") {
                                        // RELEASE_SCRIPT / ACK_SCRIPT / ACK_MULTI_SCRIPT / RELEASE_MULTI_SCRIPT
                                        if argv.len() == 4
                                            && argv[3]
                                                .starts_with(b"dbproxy:snapshot-backlog:entry:")
                                        {
                                            // RELEASE_SCRIPT: ZADD pending NX BEFORE HDEL/ZREM
                                            let member =
                                                String::from_utf8(argv[0].clone()).unwrap();
                                            let lease = &argv[1];
                                            let now: i64 = std::str::from_utf8(&argv[2])
                                                .unwrap()
                                                .parse()
                                                .unwrap();
                                            let entry_prefix =
                                                std::str::from_utf8(&argv[3]).unwrap();
                                            let matches_lease = st
                                                .hashes
                                                .get(&keys[1])
                                                .and_then(|h| h.get(&member))
                                                .is_some_and(|cur| cur == lease);
                                            if !matches_lease {
                                                b":0\r\n".to_vec()
                                            } else if st
                                                .strings
                                                .contains_key(&format!("{entry_prefix}{member}"))
                                                && st.fail_next_release_zadd_oom
                                            {
                                                st.fail_next_release_zadd_oom = false;
                                                b"-OOM command not allowed when used memory > 'maxmemory'.\r\n"
                                                    .to_vec()
                                            } else {
                                                if st.strings.contains_key(&format!(
                                                    "{entry_prefix}{member}"
                                                )) {
                                                    st.zsets
                                                        .entry(keys[2].clone())
                                                        .or_default()
                                                        .entry(member.clone())
                                                        .or_insert(now);
                                                }
                                                if let Some(h) = st.hashes.get_mut(&keys[1]) {
                                                    h.remove(&member);
                                                }
                                                if let Some(z) = st.zsets.get_mut(&keys[0]) {
                                                    z.remove(&member);
                                                }
                                                b":1\r\n".to_vec()
                                            }
                                        } else if argv.len() == 5 {
                                            // ACK_SCRIPT
                                            let lease = &argv[0];
                                            let member =
                                                String::from_utf8(argv[1].clone()).unwrap();
                                            let encoded = &argv[2];
                                            let entry_prefix =
                                                std::str::from_utf8(&argv[3]).unwrap();
                                            let now: i64 = std::str::from_utf8(&argv[4])
                                                .unwrap()
                                                .parse()
                                                .unwrap();
                                            let matches_lease = st
                                                .hashes
                                                .get(&keys[1])
                                                .and_then(|h| h.get(&member))
                                                .is_some_and(|cur| cur == lease);
                                            let code = if !matches_lease {
                                                0
                                            } else {
                                                let full_key = format!("{entry_prefix}{member}");
                                                match st.strings.get(&full_key) {
                                                    None => {
                                                        if let Some(h) = st.hashes.get_mut(&keys[1]) {
                                                            h.remove(&member);
                                                        }
                                                        if let Some(z) = st.zsets.get_mut(&keys[0]) {
                                                            z.remove(&member);
                                                        }
                                                        1
                                                    }
                                                    Some(cur) if cur == encoded => {
                                                        st.strings.remove(&full_key);
                                                        if let Some(h) = st.hashes.get_mut(&keys[1]) {
                                                            h.remove(&member);
                                                        }
                                                        if let Some(z) = st.zsets.get_mut(&keys[0]) {
                                                            z.remove(&member);
                                                        }
                                                        1
                                                    }
                                                    Some(_) => {
                                                        st.zsets
                                                            .entry(keys[2].clone())
                                                            .or_default()
                                                            .entry(member.clone())
                                                            .or_insert(now);
                                                        if let Some(h) = st.hashes.get_mut(&keys[1]) {
                                                            h.remove(&member);
                                                        }
                                                        if let Some(z) = st.zsets.get_mut(&keys[0]) {
                                                            z.remove(&member);
                                                        }
                                                        2
                                                    }
                                                }
                                            };
                                            format!(":{code}\r\n").into_bytes()
                                        } else {
                                            b"*0\r\n".to_vec()
                                        }
                                    } else {
                                        b"+OK\r\n".to_vec()
                                    }
                                }
                                "WAITAOF" => {
                                    if st.drop_first_waitaof && !st.dropped_once {
                                        st.dropped_once = true;
                                        disconnect_now = true;
                                        Vec::new()
                                    } else {
                                        st.fsynced_offset = st.fsynced_offset.max(client_woff);
                                        let fsynced = st.fsynced_offset;
                                        st.waitaof_checks.push((id, client_woff, fsynced));
                                        b"*2\r\n:1\r\n:0\r\n".to_vec()
                                    }
                                }
                                "HLEN" => {
                                    let key = String::from_utf8(args[1].clone()).unwrap();
                                    let len = st.hashes.get(&key).map_or(0, HashMap::len);
                                    format!(":{len}\r\n").into_bytes()
                                }
                                "ZCARD" => {
                                    let key = String::from_utf8(args[1].clone()).unwrap();
                                    let len = st.zsets.get(&key).map_or(0, BTreeMap::len);
                                    format!(":{len}\r\n").into_bytes()
                                }
                                "ZRANGE" => {
                                    let key = String::from_utf8(args[1].clone()).unwrap();
                                    if let Some(z) = st.zsets.get(&key)
                                        && let Some((member, &score)) = z
                                            .iter()
                                            .min_by(|(ma, sa), (mb, sb)| sa.cmp(sb).then_with(|| ma.cmp(mb)))
                                    {
                                        let s = score.to_string();
                                        format!(
                                            "*2\r\n${}\r\n{member}\r\n${}\r\n{s}\r\n",
                                            member.len(),
                                            s.len()
                                        )
                                        .into_bytes()
                                    } else {
                                        b"*0\r\n".to_vec()
                                    }
                                }
                                _ => b"+OK\r\n".to_vec(),
                            }
                        };
                        if disconnect_now || writer.write_all(&reply).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (url, state)
    }

    fn snap(request_id: &str, key: &str, payload: &[u8], ts: u64) -> SnapshotWrite {
        SnapshotWrite {
            request_id: request_id.to_string(),
            record: RecordKey::new("player", key).unwrap(),
            schema: "player.snapshot".to_string(),
            schema_version: 1,
            payload: payload.to_vec(),
            expected_revision: None,
            updated_at_unix_ms: ts,
        }
    }

    #[tokio::test]
    async fn late_retry_preserves_newer_snapshot_and_hot_key_score_and_quarantine_checks_version() {
        let (url, state) = start_stateful_redis(true).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        // 1. Request A writes on conn 0, then drops during WAITAOF (response lost).
        let write_a = snap("req-A", "hero-1", b"old-A", 10);
        assert!(backlog.enqueue(write_a.clone()).await.is_err());
        let first_write_offset = state.lock().unwrap().write_offset;
        assert!(first_write_offset >= 1);

        // 2. Retry of A on a new connection refreshes the dedup marker (advancing client_woff >= 1)
        //    so WAITAOF confirms durability covering the original write.
        backlog.enqueue(write_a.clone()).await.unwrap();
        {
            let st = state.lock().unwrap();
            let &(_, retry_client_woff, fsynced) = st.waitaof_checks.last().unwrap();
            assert!(
                retry_client_woff > first_write_offset && fsynced >= retry_client_woff,
                "reconnected duplicate retry must advance connection write offset before WAITAOF"
            );
        }

        // Capture initial pending score for hot-key starvation check (M6).
        let member = RedisSnapshotBacklog::member(&write_a.record);
        let initial_score =
            state.lock().unwrap().zsets["dbproxy:snapshot-backlog:pending"][&member];
        tokio::time::sleep(Duration::from_millis(5)).await;

        // 3. Newer write B arrives and confirms; pending score stays at initial_score (ZADD NX).
        let write_b = snap("req-B", "hero-1", b"new-B", 20);
        backlog.enqueue(write_b.clone()).await.unwrap();
        assert_eq!(
            state.lock().unwrap().zsets["dbproxy:snapshot-backlog:pending"][&member],
            initial_score,
            "hot key updates must preserve earliest pending score"
        );

        // 4. Late retry of A with original request_id must stay idempotent WITHOUT overwriting B!
        backlog.enqueue(write_a.clone()).await.unwrap();

        // 5. Reusing req-A with different content returns IdempotencyConflict while sibling succeeds.
        let outcomes = backlog
            .enqueue_multi_outcomes(&[
                snap("req-C", "hero-2", b"ok-C", 30),
                snap("req-A", "hero-1", b"tampered-A", 10),
            ])
            .await
            .unwrap();
        assert!(outcomes[0].is_ok());
        assert!(matches!(
            &outcomes[1],
            Err(StorageError::Core(StoreError::IdempotencyConflict {
                request_id
            })) if request_id == "req-A"
        ));

        // 6. Claiming hero-1 yields B (not A!).
        let leases = backlog.claim_multi(30_000, 10).await.unwrap();
        let hero1_lease = leases
            .iter()
            .find(|l| l.request.record.key == "hero-1")
            .expect("hero-1 lease");
        assert_eq!(hero1_lease.request.payload, b"new-B");
        assert_eq!(hero1_lease.request.request_id, "req-B");

        // 7. Quarantine version/lease check (H2 criterion 3): if a newer update D arrives while
        //    hero1_lease is held, quarantining hero1_lease records raw bytes, returns Superseded,
        //    and leaves D pending for persistence!
        let write_d = snap("req-D", "hero-1", b"newest-D", 40);
        backlog.enqueue(write_d).await.unwrap();
        let q_ack = backlog
            .quarantine_multi(&[(hero1_lease, "simulated poison entry")])
            .await
            .unwrap();
        assert_eq!(q_ack, vec![SnapshotBacklogAck::Superseded]);
        assert_eq!(backlog.quarantined_count().await.unwrap(), 1);
        let reclaimed = backlog
            .claim(30_000)
            .await
            .unwrap()
            .expect("D must remain claimable");
        assert_eq!(reclaimed.request.payload, b"newest-D");
    }

    #[tokio::test]
    async fn partial_oom_after_pending_marker_retries_safely_and_respects_superseding_write() {
        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        // Case A: -OOM hits right after P: marker before entry_key/ZADD; retry must NOT skip writing entry_key!
        state.lock().unwrap().fail_next_entry_set_oom = true;
        let write_1 = snap("oom-req-1", "hero-oom-1", b"payload-1", 10);
        assert!(backlog.enqueue(write_1.clone()).await.is_err());
        {
            let st = state.lock().unwrap();
            let rk = RedisSnapshotBacklog::request_key("oom-req-1");
            assert!(
                st.strings[&rk].starts_with(b"P:"),
                "interrupted enqueue must leave uncommitted P: marker"
            );
        }
        backlog.enqueue(write_1.clone()).await.unwrap();
        let claimed = backlog
            .claim(30_000)
            .await
            .unwrap()
            .expect("retry after P: marker must materialize snapshot");
        assert_eq!(claimed.request.payload, b"payload-1");
        backlog.ack(&claimed).await.unwrap();

        // Case B: -OOM hits after P: marker for A, then newer B succeeds, then A retries -> B stays intact!
        state.lock().unwrap().fail_next_entry_set_oom = true;
        let write_a = snap("oom-req-A", "hero-oom-2", b"stale-A", 10);
        assert!(backlog.enqueue(write_a.clone()).await.is_err());
        let write_b = snap("oom-req-B", "hero-oom-2", b"newer-B", 20);
        backlog.enqueue(write_b).await.unwrap();
        backlog.enqueue(write_a).await.unwrap();

        let final_lease = backlog
            .claim(30_000)
            .await
            .unwrap()
            .expect("hero-oom-2 must be claimable");
        assert_eq!(final_lease.request.payload, b"newer-B");
        assert_eq!(final_lease.request.request_id, "oom-req-B");
    }

    #[tokio::test]
    async fn cross_version_v076_entries_preserve_newer_snapshot_across_overwrite_and_claim() {
        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        // Subcase 1: v0.7.6 legacy entry (no request_key) overwritten by v0.7.7 B, then A retries on v0.7.7.
        let legacy_a = snap("v076-req-A1", "hero-v1", b"v076-A1", 10);
        let member1 = RedisSnapshotBacklog::member(&legacy_a.record);
        let raw_a1 = bincode::serde::encode_to_vec(&legacy_a, bincode::config::standard()).unwrap();
        {
            let mut st = state.lock().unwrap();
            st.strings
                .insert(format!("dbproxy:snapshot-backlog:entry:{member1}"), raw_a1);
            st.zsets
                .entry("dbproxy:snapshot-backlog:pending".to_string())
                .or_default()
                .insert(member1.clone(), 1_000);
        }
        let newer_b1 = snap("v077-req-B1", "hero-v1", b"v077-B1", 20);
        backlog.enqueue(newer_b1).await.unwrap();
        backlog.enqueue(legacy_a).await.unwrap();
        let lease1 = backlog.claim(30_000).await.unwrap().expect("hero-v1 lease");
        assert_eq!(lease1.request.payload, b"v077-B1");
        backlog.ack(&lease1).await.unwrap();

        // Subcase 2: v0.7.6 sequenced entry (\0Q1:seq:bincode, no request_key) claimed + ACKed by v0.7.7 worker,
        // then v0.7.7 B arrives, then A retries on v0.7.7 -> B must win!
        let seq_a2 = snap("v076-req-A2", "hero-v2", b"v076-A2", 10);
        let member2 = RedisSnapshotBacklog::member(&seq_a2.record);
        let mut raw_a2 = b"\0Q1:500:".to_vec();
        raw_a2.extend_from_slice(
            &bincode::serde::encode_to_vec(&seq_a2, bincode::config::standard()).unwrap(),
        );
        {
            let mut st = state.lock().unwrap();
            st.strings
                .insert(format!("dbproxy:snapshot-backlog:entry:{member2}"), raw_a2);
            st.zsets
                .entry("dbproxy:snapshot-backlog:pending".to_string())
                .or_default()
                .insert(member2.clone(), 1_000);
        }
        let claimed_a2 = backlog.claim(30_000).await.unwrap().expect("claim A2");
        assert_eq!(claimed_a2.request.payload, b"v076-A2");
        backlog.ack(&claimed_a2).await.unwrap();

        let newer_b2 = snap("v077-req-B2", "hero-v2", b"v077-B2", 20);
        backlog.enqueue(newer_b2).await.unwrap();
        backlog.enqueue(seq_a2).await.unwrap();
        let lease2 = backlog.claim(30_000).await.unwrap().expect("hero-v2 lease");
        assert_eq!(lease2.request.payload, b"v077-B2");
    }

    #[tokio::test]
    async fn atomic_enqueue_multi_aborts_whole_subbatch_on_conflict_without_partial_writes() {
        let (url, _state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        let base = snap("atomic-req-1", "hero-a1", b"original", 1);
        backlog.enqueue(base).await.unwrap();
        let initial_lease = backlog.claim(30_000).await.unwrap().unwrap();
        backlog.ack(&initial_lease).await.unwrap();

        let err = backlog
            .enqueue_multi(&[
                snap("atomic-req-2", "hero-a2", b"should-not-write", 2),
                snap("atomic-req-1", "hero-a1", b"tampered", 2),
            ])
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            StorageError::Core(StoreError::IdempotencyConflict { ref request_id })
                if request_id == "atomic-req-1"
        ));
        assert!(
            backlog.claim(30_000).await.unwrap().is_none(),
            "atomic enqueue_multi must not leave hero-a2 partially queued on sibling conflict"
        );
    }

    #[tokio::test]
    async fn corrupt_claim_is_quarantined_without_losing_siblings_and_quarantine_oom_keeps_lease() {
        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url)
            .await
            .unwrap()
            .with_max_quarantine_entries(2);

        let healthy = snap("ok-sibling", "hero-ok", b"good", 1);
        backlog.enqueue(healthy).await.unwrap();

        // Inject a corrupt entry alongside healthy in pending.
        {
            let mut st = state.lock().unwrap();
            st.strings.insert(
                "dbproxy:snapshot-backlog:entry:6:player:7:corrupt".to_string(),
                b"\0Q1:not-a-number:garbage".to_vec(),
            );
            st.zsets
                .entry("dbproxy:snapshot-backlog:pending".to_string())
                .or_default()
                .insert("6:player:7:corrupt".to_string(), 1);
        }

        let leases = backlog.claim_multi(30_000, 10).await.unwrap();
        assert_eq!(leases.len(), 1);
        assert_eq!(leases[0].request.request_id, "ok-sibling");
        assert_eq!(backlog.stats().await.unwrap().quarantined, 1);

        // If quarantine HSET hits -OOM, the lease must stay in processing/leases (not lost!).
        state.lock().unwrap().fail_next_quarantine_hset_oom = true;
        assert!(
            backlog
                .quarantine_multi(&[(&leases[0], "oom test")])
                .await
                .is_err()
        );
        assert!(
            state.lock().unwrap().hashes["dbproxy:snapshot-backlog:leases"]
                .contains_key(&RedisSnapshotBacklog::member(&leases[0].request.record)),
            "failed quarantine write must preserve active lease for recovery"
        );

        // Succeeds on retry; then add 2 more quarantined entries to verify FIFO cap = 2.
        backlog
            .quarantine_multi(&[(&leases[0], "poison-2")])
            .await
            .unwrap();
        assert_eq!(backlog.stats().await.unwrap().quarantined, 2);

        backlog
            .enqueue(snap("poison-3", "hero-p3", b"p3", 3))
            .await
            .unwrap();
        let lease_p3 = backlog.claim(30_000).await.unwrap().unwrap();
        backlog
            .quarantine_multi(&[(&lease_p3, "poison-3")])
            .await
            .unwrap();
        assert_eq!(
            backlog.stats().await.unwrap().quarantined,
            2,
            "FIFO cap must bound quarantine hash size"
        );
    }

    #[tokio::test]
    async fn upgrade_backfill_seeds_committed_v076_requests_so_late_retry_preserves_newer_write() {
        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        // A was committed & ACKed in v0.7.6 (so Redis has NO entry and NO req: key for A).
        let write_a = snap("v076-acked-A", "hero-upgrade", b"old-acked-A", 10);
        let seeded = backlog
            .seed_committed_idempotency_requests(&[
                crate::CommittedIdempotencyRecord::from_snapshot_write(&write_a, 60_000).unwrap(),
            ])
            .await
            .unwrap();
        assert_eq!(seeded, 1);

        // Marker must carry seq 0 via C:<fp>:0 so it never outranks newer writes.
        {
            let st = state.lock().unwrap();
            let rk = RedisSnapshotBacklog::request_key(&write_a.request_id);
            let marker = std::str::from_utf8(&st.strings[&rk]).unwrap();
            assert!(marker.starts_with("C:") && marker.ends_with(":0"));
        }

        // B is enqueued & accepted on the upgraded server.
        let write_b = snap("v077-new-B", "hero-upgrade", b"newer-B", 20);
        backlog.enqueue(write_b).await.unwrap();

        // Late retry of A returns idempotent Ok without overwriting B in Redis!
        backlog.enqueue(write_a.clone()).await.unwrap();

        // Tampered retry of A is rejected with IdempotencyConflict.
        let tampered_a = snap("v076-acked-A", "hero-upgrade", b"tampered-A", 10);
        assert!(matches!(
            backlog.enqueue(tampered_a).await,
            Err(StorageError::Core(StoreError::IdempotencyConflict { ref request_id }))
                if request_id == "v076-acked-A"
        ));

        // Claiming yields B (not A!).
        let lease = backlog
            .claim(30_000)
            .await
            .unwrap()
            .expect("B must survive");
        assert_eq!(lease.request.request_id, "v077-new-B");
        assert_eq!(lease.request.payload, b"newer-B");
    }

    #[tokio::test]
    async fn claim_oom_before_zrem_never_orphans_pending_entry_and_lua_ordering_is_enforced() {
        // Verify Lua scripts themselves enforce Item 6 invariants.
        assert!(!crate::backlog::CLAIM_SCRIPT.contains("ZPOPMIN"));
        assert!(!crate::backlog::CLAIM_MULTI_SCRIPT.contains("ZPOPMIN"));
        assert!(crate::backlog::CLAIM_SCRIPT.contains("ZRANGE', KEYS[1], 0"));
        assert!(crate::backlog::CLAIM_MULTI_SCRIPT.contains("ZRANGE', KEYS[1], 0"));
        let zrem_pos = crate::backlog::CLAIM_SCRIPT
            .rfind("ZREM', KEYS[1], member")
            .expect("CLAIM_SCRIPT must ZREM pending");
        let hset_pos = crate::backlog::CLAIM_SCRIPT
            .rfind("HSET', KEYS[3], member, lease")
            .expect("CLAIM_SCRIPT must HSET lease");
        assert!(
            hset_pos < zrem_pos,
            "CLAIM_SCRIPT must persist lease before removing from pending"
        );

        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        let item = snap("claim-oom-1", "hero-claim-oom", b"safe-payload", 10);
        backlog.enqueue(item).await.unwrap();

        // Inject -OOM after backfill/before lease creation during claim: entry MUST remain in pending!
        state.lock().unwrap().fail_next_claim_lease_oom = true;
        assert!(backlog.claim(30_000).await.is_err());
        assert_eq!(
            backlog.stats().await.unwrap().pending,
            1,
            "OOM during claim must not orphan entry out of pending"
        );

        // Retry claim succeeds cleanly without losing the entry.
        let claimed = backlog
            .claim(30_000)
            .await
            .unwrap()
            .expect("entry must still be claimable after mid-claim OOM");
        assert_eq!(claimed.request.request_id, "claim-oom-1");
        assert_eq!(claimed.request.payload, b"safe-payload");
    }

    #[tokio::test]
    async fn atomic_enqueue_multi_detects_conflict_against_displaced_legacy_entry_across_slots() {
        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        // K1 holds an untagged v0.7.6 legacy entry A (no request_key in Redis yet).
        let legacy_a = snap("legacy-A", "K1", b"orig-A-on-K1", 10);
        let member_k1 = RedisSnapshotBacklog::member(&legacy_a.record);
        let raw_a = bincode::serde::encode_to_vec(&legacy_a, bincode::config::standard()).unwrap();
        {
            let mut st = state.lock().unwrap();
            st.strings
                .insert(format!("dbproxy:snapshot-backlog:entry:{member_k1}"), raw_a);
            st.zsets
                .entry("dbproxy:snapshot-backlog:pending".to_string())
                .or_default()
                .insert(member_k1.clone(), 1_000);
        }

        // Atomic batch [B@K1, A@K2]: A@K2 conflicts with legacy A displaced from K1.
        // Entire batch MUST abort without overwriting K1 or writing K2!
        let err = backlog
            .enqueue_multi(&[
                snap("batch-B", "K1", b"new-B-on-K1", 20),
                snap("legacy-A", "K2", b"reused-A-on-K2", 20),
            ])
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            StorageError::Core(StoreError::IdempotencyConflict { ref request_id })
                if request_id == "legacy-A"
        ));

        // Verify K1 still holds original legacy A and K2 was never queued.
        let leases = backlog.claim_multi(30_000, 10).await.unwrap();
        assert_eq!(leases.len(), 1);
        assert_eq!(leases[0].request.record.key, "K1");
        assert_eq!(leases[0].request.request_id, "legacy-A");
        assert_eq!(leases[0].request.payload, b"orig-A-on-K1");
    }

    #[tokio::test]
    async fn quarantine_partial_meta_oom_retry_reuses_deterministic_qid_without_orphan_payloads() {
        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url)
            .await
            .unwrap()
            .with_max_quarantine_entries(4);

        backlog
            .enqueue(snap("poison-retry", "hero-poison", b"bad", 1))
            .await
            .unwrap();
        let lease = backlog.claim(30_000).await.unwrap().unwrap();

        // Fail with -OOM right after HSET payloads, before HSET meta.
        state.lock().unwrap().fail_next_quarantine_meta_oom = true;
        assert!(
            backlog
                .quarantine_multi(&[(&lease, "err-1")])
                .await
                .is_err()
        );

        // Retry with the same lease succeeds and overwrites the same deterministic qid (no orphan!).
        let acks = backlog
            .quarantine_multi(&[(&lease, "err-1")])
            .await
            .unwrap();
        assert_eq!(acks, vec![SnapshotBacklogAck::Removed]);

        let st = state.lock().unwrap();
        let payload_len = st.hashes["dbproxy:snapshot-backlog:quarantine:payloads"].len();
        let meta_len = st.hashes["dbproxy:snapshot-backlog:quarantine:meta"].len();
        let order_len = st.lists["dbproxy:snapshot-backlog:quarantine:order"].len();
        assert_eq!(payload_len, 1);
        assert_eq!(meta_len, 1);
        assert_eq!(order_len, 1);
    }

    #[tokio::test]
    async fn claim_multi_with_quarantined_reports_claim_time_quarantined_corrupt_entries() {
        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        {
            let mut st = state.lock().unwrap();
            st.strings.insert(
                "dbproxy:snapshot-backlog:entry:6:player:9:corrupt-1".to_string(),
                b"\0Q1:bad-seq:corrupt".to_vec(),
            );
            st.zsets
                .entry("dbproxy:snapshot-backlog:pending".to_string())
                .or_default()
                .insert("6:player:9:corrupt-1".to_string(), 1);
        }

        let (leases, claim_quarantined) = backlog
            .claim_multi_with_quarantined(30_000, 10)
            .await
            .unwrap();
        assert!(leases.is_empty());
        assert_eq!(claim_quarantined, vec![SnapshotBacklogAck::Removed]);
        assert_eq!(backlog.stats().await.unwrap().quarantined, 1);
    }

    #[test]
    fn sha1_hex_matches_nist_rfc3174_vectors_and_parse_entry_fingerprint_parity() {
        // RFC 3174 / NIST FIPS 180-4 SHA-1 test vectors
        assert_eq!(
            crate::backlog::sha1_hex(b""),
            "da39a3ee5e6b4b0d3255bfef95601890afd80709"
        );
        assert_eq!(
            crate::backlog::sha1_hex(b"abc"),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            crate::backlog::sha1_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
        assert_eq!(
            crate::backlog::sha1_hex(&vec![b'a'; 1_000_000]),
            "34aa973cd4c4daa4f61eeb2bdbad27316534016f"
        );
        // Padding boundary lengths (55, 56, 63, 64 bytes)
        assert_eq!(
            crate::backlog::sha1_hex(&[b'x'; 55]),
            "cef734ba81a024479e09eb5a75b6ddae62e6abf1"
        );
        assert_eq!(
            crate::backlog::sha1_hex(&[b'x'; 56]),
            "901305367c259952f4e7af8323f480d59f81335b"
        );
        assert_eq!(
            crate::backlog::sha1_hex(&[b'x'; 63]),
            "0ddc4e0cccd9a12850deb5abb0853a4425559fec"
        );
        assert_eq!(
            crate::backlog::sha1_hex(&[b'x'; 64]),
            "bb2fa3ee7afb9f54c6dfb5d021f14b1ffe40c163"
        );

        // Rust snapshot_write_fingerprint must match parse_entry_mock (Lua redis.sha1hex)
        // byte-for-byte for both short (<251) and long (>=251) request IDs.
        for req_len in [1usize, 36, 250, 300] {
            let req_id = "r".repeat(req_len);
            let write = snap(&req_id, "hero-parity", b"payload-bytes-for-sha1", 42);
            let rust_fp = crate::backlog::snapshot_write_fingerprint(&write).unwrap();
            let encoded =
                bincode::serde::encode_to_vec(&write, bincode::config::standard()).unwrap();
            let (parsed_id, mock_fp, _) = parse_entry_mock(&encoded).unwrap();
            assert_eq!(parsed_id, req_id);
            assert_eq!(rust_fp.len(), 40);
            assert_eq!(rust_fp, mock_fp);
        }
    }

    #[test]
    fn lua_scripts_enforce_crash_safe_write_ordering_invariants() {
        // 1. Expired reclaim in CLAIM_SCRIPT & CLAIM_MULTI_SCRIPT: ZADD pending NX BEFORE ZREM/HDEL.
        for (name, script) in [
            ("CLAIM_SCRIPT", crate::backlog::CLAIM_SCRIPT),
            ("CLAIM_MULTI_SCRIPT", crate::backlog::CLAIM_MULTI_SCRIPT),
        ] {
            let loop_start = script
                .find("for _, member in ipairs(expired)")
                .unwrap_or_else(|| panic!("{name} missing expired reclaim loop"));
            let loop_end = script[loop_start..]
                .find("\nend")
                .map(|off| loop_start + off)
                .unwrap();
            let expired_block = &script[loop_start..loop_end];
            let zadd_pos = expired_block
                .find("ZADD', KEYS[1], 'NX'")
                .unwrap_or_else(|| panic!("{name} expired loop missing ZADD pending NX"));
            let zrem_pos = expired_block
                .find("ZREM', KEYS[2], member")
                .unwrap_or_else(|| panic!("{name} expired loop missing ZREM processing"));
            let hdel_pos = expired_block
                .find("HDEL', KEYS[3], member")
                .unwrap_or_else(|| panic!("{name} expired loop missing HDEL lease"));
            assert!(
                zadd_pos < zrem_pos && zadd_pos < hdel_pos,
                "{name} must ZADD pending NX before ZREM processing / HDEL lease"
            );
        }

        // 2. RELEASE_SCRIPT & RELEASE_MULTI_SCRIPT: ZADD pending NX BEFORE HDEL/ZREM.
        for (name, script) in [
            ("RELEASE_SCRIPT", crate::backlog::RELEASE_SCRIPT),
            ("RELEASE_MULTI_SCRIPT", crate::backlog::RELEASE_MULTI_SCRIPT),
        ] {
            let zadd_pos = script
                .find("ZADD', KEYS[3], 'NX'")
                .unwrap_or_else(|| panic!("{name} missing ZADD pending NX"));
            let hdel_pos = script
                .find("HDEL', KEYS[2]")
                .unwrap_or_else(|| panic!("{name} missing HDEL lease"));
            let zrem_pos = script
                .find("ZREM', KEYS[1]")
                .unwrap_or_else(|| panic!("{name} missing ZREM processing"));
            assert!(
                zadd_pos < hdel_pos && zadd_pos < zrem_pos,
                "{name} must ZADD pending NX before HDEL lease / ZREM processing"
            );
        }

        // 3. ACK_SCRIPT, ACK_MULTI_SCRIPT, QUARANTINE_MULTI_SCRIPT superseded branch:
        //    ZADD pending NX BEFORE HDEL lease / ZREM processing.
        for (name, script) in [
            ("ACK_SCRIPT", crate::backlog::ACK_SCRIPT),
            ("ACK_MULTI_SCRIPT", crate::backlog::ACK_MULTI_SCRIPT),
            (
                "QUARANTINE_MULTI_SCRIPT",
                crate::backlog::QUARANTINE_MULTI_SCRIPT,
            ),
        ] {
            let zadd_pos = script
                .rfind("ZADD', KEYS[3], 'NX'")
                .unwrap_or_else(|| panic!("{name} missing superseded ZADD pending NX"));
            let tail = &script[zadd_pos..];
            let hdel_pos = tail.find("HDEL', KEYS[2]").unwrap_or_else(|| {
                panic!("{name} superseded branch missing HDEL lease after ZADD")
            });
            let zrem_pos = tail.find("ZREM', KEYS[1]").unwrap_or_else(|| {
                panic!("{name} superseded branch missing ZREM processing after ZADD")
            });
            assert!(
                hdel_pos > 0 && zrem_pos > 0,
                "{name} must clear processing/lease after ZADD pending NX in superseded branch"
            );
        }

        // 4. ENQUEUE_BATCH_SCRIPT: displaced_fp first-pass precheck before conflict loop.
        let enqueue = crate::backlog::ENQUEUE_BATCH_SCRIPT;
        let displaced_init = enqueue
            .find("local displaced_fp = {}")
            .expect("ENQUEUE_BATCH_SCRIPT must build displaced_fp table");
        let displaced_fill = enqueue
            .find("displaced_fp[prev_rk] = prev_fp")
            .expect("ENQUEUE_BATCH_SCRIPT must populate displaced_fp in first pass");
        let conflict_check = enqueue
            .find("elseif check_conflict(entry_key, fp, request_key, displaced_fp)")
            .expect("ENQUEUE_BATCH_SCRIPT must consult displaced_fp in conflict pass");
        assert!(
            displaced_init < displaced_fill && displaced_fill < conflict_check,
            "ENQUEUE_BATCH_SCRIPT must collect displaced_fp before checking conflicts"
        );

        // 5. ENQUEUE_BATCH_SCRIPT backfill: ZADD pending NX before C: marker SET in every backfill site.
        for backfill_site in [
            "redis.call('SET', prev_rk, 'C:' .. prev_fp .. ':' .. prev_seq_text, 'PX', retention_ms)",
            "redis.call('SET', request_key, 'C:' .. prev_fp .. ':' .. prev_seq_text, 'PX', retention_ms)",
        ] {
            let mut search_from = 0usize;
            let mut found = 0usize;
            while let Some(rel) = enqueue[search_from..].find(backfill_site) {
                let pos = search_from + rel;
                let window_start = pos.saturating_sub(140);
                let preceding = &enqueue[window_start..pos];
                assert!(
                    preceding.contains("redis.call('ZADD', KEYS[1], 'NX', score, member)"),
                    "ENQUEUE_BATCH_SCRIPT must ZADD pending NX immediately before backfill marker write: {backfill_site}"
                );
                found += 1;
                search_from = pos + backfill_site.len();
            }
            assert!(found > 0, "expected backfill marker site: {backfill_site}");
        }

        // 6. QUARANTINE_MULTI_SCRIPT: deterministic qid + LREM + RPUSH before HSET.
        let quarantine = crate::backlog::QUARANTINE_MULTI_SCRIPT;
        let qid_pos = quarantine
            .find("local qid = member .. ':' .. lease")
            .expect("QUARANTINE_MULTI_SCRIPT must compute deterministic qid");
        let lrem_pos = quarantine
            .find("redis.call('LREM', KEYS[7], 0, qid)")
            .expect("QUARANTINE_MULTI_SCRIPT must deduplicate qid with LREM");
        let rpush_pos = quarantine
            .find("redis.call('RPUSH', KEYS[7], qid)")
            .expect("QUARANTINE_MULTI_SCRIPT must track qid with RPUSH");
        let hset_payload_pos = quarantine
            .find("redis.call('HSET', KEYS[4], qid, encoded)")
            .expect("QUARANTINE_MULTI_SCRIPT must HSET payload");
        let hset_meta_pos = quarantine
            .find("redis.call('HSET', KEYS[5], qid, meta)")
            .expect("QUARANTINE_MULTI_SCRIPT must HSET meta");
        assert!(
            qid_pos < lrem_pos
                && lrem_pos < rpush_pos
                && rpush_pos < hset_payload_pos
                && hset_payload_pos < hset_meta_pos,
            "QUARANTINE_MULTI_SCRIPT must order deterministic qid -> LREM -> RPUSH -> HSET payloads -> HSET meta"
        );
    }

    #[tokio::test]
    async fn zadd_failure_during_expired_reclaim_or_release_preserves_processing_lease_for_recovery()
     {
        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        let item = snap("reclaim-oom-1", "hero-reclaim", b"important-state", 10);
        let member = RedisSnapshotBacklog::member(&item.record);
        backlog.enqueue(item).await.unwrap();
        let lease = backlog.claim(5_000).await.unwrap().unwrap();
        assert_eq!(lease.request.request_id, "reclaim-oom-1");

        // Case 1: release() fails on ZADD pending NX (-OOM) -> lease MUST remain in processing & leases.
        state.lock().unwrap().fail_next_release_zadd_oom = true;
        assert!(backlog.release(&lease).await.is_err());
        {
            let st = state.lock().unwrap();
            assert!(
                st.zsets["dbproxy:snapshot-backlog:processing"].contains_key(&member),
                "failed release ZADD must leave member in processing"
            );
            assert!(
                st.hashes["dbproxy:snapshot-backlog:leases"].contains_key(&member),
                "failed release ZADD must leave lease in leases hash"
            );
        }

        // Advance Redis clock past the 5s lease deadline to exercise expired reclaim.
        {
            let mut st = state.lock().unwrap();
            st.clock_us += 10_000_000;
            st.fail_next_reclaim_zadd_oom = true;
        }
        // Case 2: expired reclaim inside claim() fails on ZADD pending NX (-OOM) -> lease stays in processing!
        assert!(backlog.claim(30_000).await.is_err());
        {
            let st = state.lock().unwrap();
            assert!(
                st.zsets["dbproxy:snapshot-backlog:processing"].contains_key(&member),
                "failed expired-reclaim ZADD must leave member in processing"
            );
            assert!(
                st.hashes["dbproxy:snapshot-backlog:leases"].contains_key(&member),
                "failed expired-reclaim ZADD must leave lease in leases hash"
            );
        }

        // Subsequent claim recovers the expired lease and delivers the exact record cleanly.
        let recovered = backlog
            .claim(30_000)
            .await
            .unwrap()
            .expect("subsequent claim after ZADD OOM recovery must still deliver the record");
        assert_eq!(recovered.request.request_id, "reclaim-oom-1");
        assert_eq!(recovered.request.payload, b"important-state");
    }

    #[tokio::test]
    async fn startup_backfill_paginates_past_50000_rows_without_truncation_or_payload_transfer() {
        let (url, state) = start_stateful_redis(false).await;
        let backlog = RedisSnapshotBacklog::connect(&url).await.unwrap();

        // Prepare >50,000 committed receipts (50,050 rows), with item #50,001 (index 50_000) being
        // a real SnapshotWrite `A` carrying a large payload so we verify:
        // 1) NO silent 50,000-row cap — item #50,001 and #50,050 are both seeded;
        // 2) Short byte-budgeted pages (scanned_rows < limit with has_more = true) keep paging;
        // 3) Zero raw payload is ever sent to Redis EVAL (each EVAL arg chunk stays tiny);
        // 4) Late retry of A (#50,001) cannot overwrite newer accepted B!
        let total_rows = 50_050usize;
        let target_idx = 50_000usize; // 50,001st row
        let write_a = snap("v076-row-50001", "hero-50001", &vec![b'A'; 65_536], 10);
        let record_a =
            crate::CommittedIdempotencyRecord::from_snapshot_write(&write_a, 60_000).unwrap();
        let dummy_fp = "0123456789abcdef0123456789abcdef01234567".to_string();

        let mut offset = 0usize;
        let seeded = backlog
            .backfill_committed_idempotency_with(|cursor, limit| {
                if offset == 0 {
                    assert!(cursor.is_none());
                } else {
                    assert!(cursor.is_some());
                }
                // Simulate a byte-budgeted short page on the first page (16 rows < limit 256)
                // to prove pagination follows `has_more` rather than stopping on short pages.
                let page_len = if offset == 0 {
                    16usize
                } else {
                    (limit as usize).min(total_rows - offset)
                };
                let start = offset;
                let end = start + page_len;
                offset = end;
                let mut records = Vec::with_capacity(page_len);
                for idx in start..end {
                    if idx == target_idx {
                        records.push(record_a.clone());
                    } else {
                        records.push(crate::CommittedIdempotencyRecord {
                            request_id: format!("req-backfill-{idx}"),
                            fingerprint: dummy_fp.clone(),
                            remaining_ttl_ms: 60_000,
                        });
                    }
                }
                let next_cursor = records.last().map(|r| {
                    (
                        UNIX_EPOCH + Duration::from_secs((total_rows - end + 1) as u64),
                        r.request_id.clone(),
                    )
                });
                let has_more = end < total_rows;
                async move {
                    Ok(crate::CommittedIdempotencyPage {
                        records,
                        next_cursor,
                        scanned_rows: page_len,
                        has_more,
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(
            seeded, total_rows,
            "startup backfill must seed all {total_rows} rows with no silent 50k truncation"
        );
        // Each 256-entry SEED EVAL carries only (request_key, 40-char fp, ttl_ms) (~25 KiB max),
        // never the 64 KiB payload of write_a!
        assert!(
            state.lock().unwrap().max_seed_eval_bytes < 32 * 1024,
            "SEED_IDEMPOTENCY_SCRIPT must not transmit snapshot payloads to Redis (max eval bytes = {})",
            state.lock().unwrap().max_seed_eval_bytes
        );

        // Enqueue newer B for hero-50001, then replay late retry of A (#50,001).
        let write_b = snap("v077-new-B-50001", "hero-50001", b"newer-B-wins", 20);
        backlog.enqueue(write_b).await.unwrap();
        backlog.enqueue(write_a).await.unwrap();

        // Claiming hero-50001 must return B, proving #50,001 was seeded and blocked overwrite!
        let lease = backlog.claim(30_000).await.unwrap().unwrap();
        assert_eq!(lease.request.request_id, "v077-new-B-50001");
        assert_eq!(lease.request.payload, b"newer-B-wins");
    }
}
