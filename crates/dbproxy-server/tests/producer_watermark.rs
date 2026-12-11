//! Wave 4A 生产者幂等回执水位线端到端验收测试（覆盖设计文档 §3.1–3.3、§3.5 全量场景）。
//! End-to-end acceptance tests for producer idempotency watermarks over real TCP `DbProxyServer`.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use tiangz_dbproxy_client::{ClientConfig, ClientError, DbProxyClient, DbProxyClientPool};
use tiangz_dbproxy_core::{
    AdvanceProducerWatermarkRequest, CommitEffects, GetProducerStreamResultRequest,
    MultiRecordTransactionalWrite, OpenProducerStreamRequest, PRODUCER_MULTI_TRANSACTION_OP_KIND,
    PRODUCER_SKIP_OP_KIND, PRODUCER_WATERMARK_CAPABILITY, ProducerEnforcementMode,
    ProducerMultiTransactionOutcome, ProducerMultiTransactionalWrite, ProducerStreamResultOutcome,
    RecordKey, Revision, SealProducerEpochRequest, SkipProducerSeqOutcome,
    SkipProducerStreamSeqRequest, TradeState, TradeTransaction, TradeTransition,
    TransactionalRecordWrite, TransactionalWrite, compute_producer_multi_transaction_digest,
    format_digest_hex, format_producer_operation_id,
};
use tiangz_dbproxy_protocol::{
    DEFAULT_MAX_FRAME_BYTES, PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2, PROTOCOL_FINGERPRINT,
    PROTOCOL_VERSION, read_message, wire, write_message,
};
use tiangz_dbproxy_server::{
    DbProxyMetrics, DbProxyServer, MemoryBackend, ServerConfig, TenantBackend,
};
use tokio::{net::TcpStream, sync::watch, task::JoinHandle};

const TOKEN: &str = "watermark-acceptance-token-0123456789";

struct TestServer {
    endpoint: String,
    backend: Arc<MemoryBackend>,
    metrics: Arc<DbProxyMetrics>,
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl TestServer {
    async fn start_with_backend(backend: Arc<MemoryBackend>) -> Self {
        let metrics = Arc::new(DbProxyMetrics::default());
        let mut config = ServerConfig::new(SocketAddr::from(([127, 0, 0, 1], 0)), TOKEN);
        config.metrics = Arc::clone(&metrics);
        let server = DbProxyServer::bind(config, backend.clone()).await.unwrap();
        let endpoint = server.local_addr().unwrap().to_string();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            server.serve(shutdown_rx).await.unwrap();
        });
        Self {
            endpoint,
            backend,
            metrics,
            shutdown,
            task,
        }
    }

    async fn start() -> Self {
        Self::start_with_backend(Arc::new(MemoryBackend::new(4).unwrap())).await
    }

    async fn stop(self) {
        let _ = self.shutdown.send(true);
        self.task.await.unwrap();
    }
}

fn record_write(
    namespace: &str,
    key: &str,
    expected_revision: u64,
    payload: &[u8],
) -> TransactionalRecordWrite {
    TransactionalRecordWrite {
        record: RecordKey::new(namespace, key).unwrap(),
        schema: format!("{namespace}.v1"),
        schema_version: 1,
        expected_revision: Revision(expected_revision),
        payload: payload.to_vec(),
        updated_at_unix_ms: 1_700_000_000_123,
    }
}

async fn connect_client(endpoint: &str, name: &str) -> DbProxyClient {
    DbProxyClient::connect(
        ClientConfig::new(endpoint, TOKEN, name)
            .with_required_capability(PRODUCER_WATERMARK_CAPABILITY),
    )
    .await
    .unwrap()
}

fn assert_remote_code<T>(result: Result<T, ClientError>, expected: wire::ErrorCode) {
    match result {
        Err(ClientError::Remote(error)) => assert_eq!(
            error.code, expected,
            "expected {:?}, got {:?}: {}",
            expected, error.code, error.message
        ),
        Ok(_) => panic!("expected remote error {:?}, got Ok(_)", expected),
        Err(other) => panic!("expected remote error {:?}, got Err({:?})", expected, other),
    }
}

#[tokio::test]
async fn happy_path_replay_get_result_and_digest_conflict_with_shared_golden_digest() {
    let server = TestServer::start().await;
    let client = connect_client(&server.endpoint, "watermark-happy").await;
    assert!(client.supports_producer_watermark());

    let stream = client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "trade-producer-1".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(64),
            enforcement_mode: None,
        })
        .await
        .unwrap();
    assert_eq!(stream.active_epoch, 1);
    assert_eq!(stream.retired_through, 0);
    assert_eq!(stream.sealed_max_epoch, 0);
    assert_eq!(stream.max_unacked_window, 64);
    assert_eq!(stream.enforcement_mode, ProducerEnforcementMode::Enforce);

    // 共享给 TypeScript SDK 对照的规范化摘要测试向量（故意乱序输入 writes，含多字节 UTF-8 与二进制 NUL）。
    let golden_writes = vec![
        TransactionalRecordWrite {
            record: RecordKey::new("wallet", "p1").unwrap(),
            schema: "account.v1".to_string(),
            schema_version: 2,
            expected_revision: Revision(0),
            payload: b"gold=100\0".to_vec(),
            updated_at_unix_ms: 1_700_000_000_001,
        },
        TransactionalRecordWrite {
            record: RecordKey::new("bag", "p2-\u{4e2d}\u{6587}").unwrap(),
            schema: "account.v1".to_string(),
            schema_version: 2,
            expected_revision: Revision(0),
            payload: b"sword=1".to_vec(),
            updated_at_unix_ms: 1_700_000_000_001,
        },
    ];
    let golden_digest =
        compute_producer_multi_transaction_digest(&golden_writes, b"ok-result").unwrap();
    assert_eq!(
        format_digest_hex(&golden_digest),
        format_digest_hex(
            &compute_producer_multi_transaction_digest(
                &[golden_writes[1].clone(), golden_writes[0].clone()],
                b"ok-result",
            )
            .unwrap()
        )
    );

    let write_req = ProducerMultiTransactionalWrite::new(
        "trade-producer-1",
        1,
        1,
        1,
        golden_writes.clone(),
        b"ok-result".to_vec(),
    )
    .unwrap();
    let applied = client
        .write_producer_multi_transaction(write_req.clone())
        .await
        .unwrap();
    assert!(matches!(
        applied,
        ProducerMultiTransactionOutcome::Applied { ref operation_id, ref records, ref result }
            if operation_id == "tz:ps:v1:trade-producer-1:1:1"
            && records.len() == 2
            && result == b"ok-result"
    ));

    // 原样重投（含顺序互换后的同义 writes）：命中相同摘要，回放 Duplicate 且不二次递增版本。
    let reordered_req = ProducerMultiTransactionalWrite::new(
        "trade-producer-1",
        1,
        1,
        1,
        vec![golden_writes[1].clone(), golden_writes[0].clone()],
        b"ok-result".to_vec(),
    )
    .unwrap();
    let duplicate = client
        .write_producer_multi_transaction(reordered_req)
        .await
        .unwrap();
    assert!(matches!(
        duplicate,
        ProducerMultiTransactionOutcome::Duplicate { ref operation_id, ref records, ref result }
            if operation_id == "tz:ps:v1:trade-producer-1:1:1"
            && records.iter().all(|r| r.new_revision == Revision(1))
            && result == b"ok-result"
    ));

    // 同身份携带不同载荷 -> 返回确定性 OperationConflict。
    let mut conflicting_writes = golden_writes.clone();
    conflicting_writes[0].payload = b"gold=999\0".to_vec();
    let conflict_req = ProducerMultiTransactionalWrite::new(
        "trade-producer-1",
        1,
        1,
        1,
        conflicting_writes,
        b"ok-result".to_vec(),
    )
    .unwrap();
    assert_remote_code(
        client.write_producer_multi_transaction(conflict_req).await,
        wire::ErrorCode::OperationConflict,
    );

    // GetProducerStreamResult 精确读回同一身份结果与摘要。
    let fetched = client
        .get_producer_stream_result(GetProducerStreamResultRequest {
            producer_id: "trade-producer-1".to_string(),
            epoch: 1,
            seq: 1,
            owner_epoch: Some(1),
        })
        .await
        .unwrap()
        .expect("result must exist");
    assert_eq!(fetched.operation_id, "tz:ps:v1:trade-producer-1:1:1");
    assert_eq!(fetched.op_kind, PRODUCER_MULTI_TRANSACTION_OP_KIND);
    assert_eq!(fetched.request_digest, golden_digest);
    assert!(matches!(
        fetched.outcome,
        ProducerStreamResultOutcome::Applied { ref records, ref result }
            if records.len() == 2 && result == b"ok-result"
    ));

    // 尚未写入的窗口内序号返回 None。
    let absent = client
        .get_producer_stream_result(GetProducerStreamResultRequest {
            producer_id: "trade-producer-1".to_string(),
            epoch: 1,
            seq: 2,
            owner_epoch: None,
        })
        .await
        .unwrap();
    assert!(absent.is_none());

    server.stop().await;
}

#[tokio::test]
async fn gap_blocks_advance_skip_tombstones_gap_and_wins_against_late_write() {
    let server = TestServer::start().await;
    let client = connect_client(&server.endpoint, "watermark-gap").await;

    client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "gap-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(64),
            enforcement_mode: None,
        })
        .await
        .unwrap();

    // 复现设计文档 §3.3 经典场景：先推进到 W = 40。
    for seq in 1..=40_u64 {
        let req = ProducerMultiTransactionalWrite::new(
            "gap-prod",
            1,
            1,
            seq,
            vec![record_write("acct", &format!("k-{seq}"), 0, b"v1")],
            format!("res-{seq}").into_bytes(),
        )
        .unwrap();
        client.write_producer_multi_transaction(req).await.unwrap();
    }
    let adv40 = client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "gap-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 0,
            new_w: 40,
        })
        .await
        .unwrap();
    assert_eq!(adv40.retired_through, 40);
    assert!(adv40.advanced);

    // 41 和 43 已提交，42 缺号。
    let req41 = ProducerMultiTransactionalWrite::new(
        "gap-prod",
        1,
        1,
        41,
        vec![record_write("acct", "k-41", 0, b"v41")],
        b"res-41".to_vec(),
    )
    .unwrap();
    client
        .write_producer_multi_transaction(req41.clone())
        .await
        .unwrap();
    let req43 = ProducerMultiTransactionalWrite::new(
        "gap-prod",
        1,
        1,
        43,
        vec![record_write("acct", "k-43", 0, b"v43")],
        b"res-43".to_vec(),
    )
    .unwrap();
    client
        .write_producer_multi_transaction(req43)
        .await
        .unwrap();

    // 直接推到 43 被 42 缺号阻断。
    assert_remote_code(
        client
            .advance_producer_watermark(AdvanceProducerWatermarkRequest {
                producer_id: "gap-prod".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 40,
                new_w: 43,
            })
            .await,
        wire::ErrorCode::ProducerWatermarkConflict,
    );

    // 推进到 41 成功。
    let adv41 = client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "gap-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 40,
            new_w: 41,
        })
        .await
        .unwrap();
    assert_eq!(adv41.retired_through, 41);
    assert!(adv41.advanced);

    // 相同参数重试推进返回当前已达水位（advanced: false）。
    let adv41_retry = client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "gap-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 40,
            new_w: 41,
        })
        .await
        .unwrap();
    assert_eq!(adv41_retry.retired_through, 41);
    assert!(!adv41_retry.advanced);

    // 过期 expected_w 试图继续推进超出 current_w -> CAS 冲突拒绝。
    assert_remote_code(
        client
            .advance_producer_watermark(AdvanceProducerWatermarkRequest {
                producer_id: "gap-prod".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 40,
                new_w: 43,
            })
            .await,
        wire::ErrorCode::ProducerWatermarkConflict,
    );

    // 对已生效的 43 调用 Skip -> 返回原执行结果，绝不覆盖！
    let skip43 = client
        .skip_producer_stream_seq(SkipProducerStreamSeqRequest {
            producer_id: "gap-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            seq: 43,
            reason: "should-not-overwrite".to_string(),
        })
        .await
        .unwrap();
    assert!(matches!(
        skip43,
        SkipProducerSeqOutcome::AlreadyApplied { ref operation_id, ref result, .. }
            if operation_id == "tz:ps:v1:gap-prod:1:43" && result == b"res-43"
    ));

    // 对未生效的 42 调用 Skip 占住序号。
    let skip42 = client
        .skip_producer_stream_seq(SkipProducerStreamSeqRequest {
            producer_id: "gap-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            seq: 42,
            reason: "client-cancelled-lost-intent".to_string(),
        })
        .await
        .unwrap();
    assert!(matches!(
        skip42,
        SkipProducerSeqOutcome::Skipped { ref operation_id, ref reason }
            if operation_id == "tz:ps:v1:gap-prod:1:42" && reason == "client-cancelled-lost-intent"
    ));
    let skip42_retry = client
        .skip_producer_stream_seq(SkipProducerStreamSeqRequest {
            producer_id: "gap-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            seq: 42,
            reason: "retry-skip".to_string(),
        })
        .await
        .unwrap();
    assert!(matches!(
        skip42_retry,
        SkipProducerSeqOutcome::AlreadySkipped { ref reason, .. }
            if reason == "client-cancelled-lost-intent"
    ));

    // 42 封存先到后，迟到的原 42 写入只能读到已撤销结果且不得修改快照表！
    let late42 = ProducerMultiTransactionalWrite::new(
        "gap-prod",
        1,
        1,
        42,
        vec![record_write(
            "acct",
            "k-42-never-written",
            0,
            b"must-not-land",
        )],
        b"res-42".to_vec(),
    )
    .unwrap();
    let late42_outcome = client
        .write_producer_multi_transaction(late42)
        .await
        .unwrap();
    assert!(matches!(
        late42_outcome,
        ProducerMultiTransactionOutcome::Skipped { ref operation_id, ref reason }
            if operation_id == "tz:ps:v1:gap-prod:1:42" && reason == "client-cancelled-lost-intent"
    ));
    assert!(
        client
            .load(&RecordKey::new("acct", "k-42-never-written").unwrap())
            .await
            .unwrap()
            .is_none(),
        "skipped seq must never mutate business snapshots"
    );

    // GetProducerStreamResult 读到 42 的 skipped 终态记录。
    let fetched42 = client
        .get_producer_stream_result(GetProducerStreamResultRequest {
            producer_id: "gap-prod".to_string(),
            epoch: 1,
            seq: 42,
            owner_epoch: Some(1),
        })
        .await
        .unwrap()
        .expect("skipped result must be visible before watermark advance");
    assert_eq!(fetched42.op_kind, PRODUCER_SKIP_OP_KIND);
    assert!(matches!(
        fetched42.outcome,
        ProducerStreamResultOutcome::Skipped { ref reason }
            if reason == "client-cancelled-lost-intent"
    ));

    // 现在 42 和 43 均终态，推进水位线到 43 成功。
    let adv43 = client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "gap-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 41,
            new_w: 43,
        })
        .await
        .unwrap();
    assert_eq!(adv43.retired_through, 43);
    assert!(adv43.advanced);

    // 迟到重试（seq <= W）无论写、查还是 Skip 全部返回 OPERATION_EXPIRED。
    assert_remote_code(
        client.write_producer_multi_transaction(req41).await,
        wire::ErrorCode::OperationExpired,
    );
    assert_remote_code(
        client
            .get_producer_stream_result(GetProducerStreamResultRequest {
                producer_id: "gap-prod".to_string(),
                epoch: 1,
                seq: 42,
                owner_epoch: None,
            })
            .await,
        wire::ErrorCode::OperationExpired,
    );
    assert_remote_code(
        client
            .skip_producer_stream_seq(SkipProducerStreamSeqRequest {
                producer_id: "gap-prod".to_string(),
                owner_epoch: 1,
                epoch: 1,
                seq: 43,
                reason: "too-late".to_string(),
            })
            .await,
        wire::ErrorCode::OperationExpired,
    );

    server.stop().await;
}

#[tokio::test]
async fn admission_window_future_epoch_and_epoch_sealing_lifecycle() {
    let server = TestServer::start().await;
    let client = connect_client(&server.endpoint, "watermark-seal").await;

    client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "seal-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(3),
            enforcement_mode: None,
        })
        .await
        .unwrap();

    // 未分配的未来 epoch -> ProducerWindowExceeded。
    assert_remote_code(
        client
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "seal-prod",
                    1,
                    2,
                    1,
                    vec![record_write("s", "e2", 0, b"x")],
                    b"r".to_vec(),
                )
                .unwrap(),
            )
            .await,
        wire::ErrorCode::ProducerWindowExceeded,
    );

    // 超出准入窗口 (W=0, window=3 -> seq=4 越界) -> ProducerWindowExceeded。
    assert_remote_code(
        client
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "seal-prod",
                    1,
                    1,
                    4,
                    vec![record_write("s", "k4", 0, b"x")],
                    b"r".to_vec(),
                )
                .unwrap(),
            )
            .await,
        wire::ErrorCode::ProducerWindowExceeded,
    );

    // 写入 seq 1 和 seq 3（留空 seq 2）：封代被缺号阻断，且 last_seq=2 小于已落盘 3 也被拒。
    for seq in [1_u64, 3_u64] {
        client
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "seal-prod",
                    1,
                    1,
                    seq,
                    vec![record_write("s", &format!("k{seq}"), 0, b"v")],
                    b"ok".to_vec(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    assert_remote_code(
        client
            .seal_producer_epoch(SealProducerEpochRequest {
                producer_id: "seal-prod".to_string(),
                owner_epoch: 1,
                epoch: 1,
                last_seq: 2,
            })
            .await,
        wire::ErrorCode::ProducerWatermarkConflict,
    );
    assert_remote_code(
        client
            .seal_producer_epoch(SealProducerEpochRequest {
                producer_id: "seal-prod".to_string(),
                owner_epoch: 1,
                epoch: 1,
                last_seq: 3,
            })
            .await,
        wire::ErrorCode::ProducerWatermarkConflict,
    );

    // 补齐 seq 2 后推进水位线到 2，此时窗口扩展至 2 + 3 = 5，写入 seq 4 成功。
    client
        .skip_producer_stream_seq(SkipProducerStreamSeqRequest {
            producer_id: "seal-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            seq: 2,
            reason: "gap-closed".to_string(),
        })
        .await
        .unwrap();
    client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "seal-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 0,
            new_w: 2,
        })
        .await
        .unwrap();
    client
        .write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "seal-prod",
                1,
                1,
                4,
                vec![record_write("s", "k4", 0, b"v4")],
                b"ok".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();

    // 封存 epoch=1, last_seq=4 成功；原参数重试幂等返回 already_sealed=true。
    let sealed = client
        .seal_producer_epoch(SealProducerEpochRequest {
            producer_id: "seal-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            last_seq: 4,
        })
        .await
        .unwrap();
    assert_eq!(sealed.sealed_max_epoch, 1);
    assert_eq!(sealed.retired_through, 4);
    assert!(!sealed.already_sealed);

    let sealed_retry = client
        .seal_producer_epoch(SealProducerEpochRequest {
            producer_id: "seal-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            last_seq: 4,
        })
        .await
        .unwrap();
    assert!(sealed_retry.already_sealed);

    // 已封 epoch=1 的一切读写/跳过/推进全部返回 OPERATION_EXPIRED。
    assert_remote_code(
        client
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "seal-prod",
                    1,
                    1,
                    5,
                    vec![record_write("s", "k5", 0, b"v5")],
                    b"ok".to_vec(),
                )
                .unwrap(),
            )
            .await,
        wire::ErrorCode::OperationExpired,
    );
    assert_remote_code(
        client
            .get_producer_stream_result(GetProducerStreamResultRequest {
                producer_id: "seal-prod".to_string(),
                epoch: 1,
                seq: 4,
                owner_epoch: None,
            })
            .await,
        wire::ErrorCode::OperationExpired,
    );

    // 再次 OpenProducerStream 持久分配 epoch=2 并重置 retired_through=0；同参重开不重复跳代。
    let epoch2 = client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "seal-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: None,
            enforcement_mode: None,
        })
        .await
        .unwrap();
    assert_eq!(epoch2.active_epoch, 2);
    assert_eq!(epoch2.retired_through, 0);
    assert_eq!(epoch2.sealed_max_epoch, 1);

    let epoch2_reopen = client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "seal-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: None,
            enforcement_mode: None,
        })
        .await
        .unwrap();
    assert_eq!(epoch2_reopen.active_epoch, 2);

    // epoch=2 正常写入，同时已封 epoch=1 永久返回 OPERATION_EXPIRED。
    let e2_write = client
        .write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "seal-prod",
                1,
                2,
                1,
                vec![record_write("s", "e2-k1", 0, b"fresh")],
                b"e2".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(
        e2_write,
        ProducerMultiTransactionOutcome::Applied { ref operation_id, .. }
            if operation_id == "tz:ps:v1:seal-prod:2:1"
    ));
    assert_remote_code(
        client
            .get_producer_stream_result(GetProducerStreamResultRequest {
                producer_id: "seal-prod".to_string(),
                epoch: 1,
                seq: 1,
                owner_epoch: None,
            })
            .await,
        wire::ErrorCode::OperationExpired,
    );

    // epoch=2 已打开（retired_through=0）后，迟到重试 SealProducerEpoch(epoch=1, last_seq=4)
    // 仍必须幂等返回原封代结果（already_sealed=true, retired_through=4），不可错报 epoch=2 的 0。
    let late_seal_retry = client
        .seal_producer_epoch(SealProducerEpochRequest {
            producer_id: "seal-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            last_seq: 4,
        })
        .await
        .unwrap();
    assert!(late_seal_retry.already_sealed);
    assert_eq!(late_seal_retry.sealed_max_epoch, 1);
    assert_eq!(late_seal_retry.retired_through, 4);

    // 收缩 max_unacked_window 后，已落盘的高序号仍允许幂等重放 Write 与 Skip(AlreadyApplied)，
    // 而超出新窗口的全新序号必须被 ProducerWindowExceeded 拒绝。
    let e2_seq3 = ProducerMultiTransactionalWrite::new(
        "seal-prod",
        1,
        2,
        3,
        vec![record_write("s", "e2-k3", 0, b"above-shrunk-window")],
        b"e2-3".to_vec(),
    )
    .unwrap();
    client
        .write_producer_multi_transaction(e2_seq3.clone())
        .await
        .unwrap();
    let shrunk = client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "seal-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(2),
            enforcement_mode: None,
        })
        .await
        .unwrap();
    assert_eq!(shrunk.max_unacked_window, 2);
    assert!(matches!(
        client
            .write_producer_multi_transaction(e2_seq3)
            .await
            .unwrap(),
        ProducerMultiTransactionOutcome::Duplicate { ref result, .. } if result == b"e2-3"
    ));
    assert!(matches!(
        client
            .skip_producer_stream_seq(SkipProducerStreamSeqRequest {
                producer_id: "seal-prod".to_string(),
                owner_epoch: 1,
                epoch: 2,
                seq: 3,
                reason: "late-skip-after-shrink".to_string(),
            })
            .await
            .unwrap(),
        SkipProducerSeqOutcome::AlreadyApplied { ref result, .. } if result == b"e2-3"
    ));
    assert_remote_code(
        client
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "seal-prod",
                    1,
                    2,
                    4,
                    vec![record_write("s", "e2-k4", 0, b"too-far")],
                    b"e2-4".to_vec(),
                )
                .unwrap(),
            )
            .await,
        wire::ErrorCode::ProducerWindowExceeded,
    );

    server.stop().await;
}

#[tokio::test]
async fn two_instance_takeover_fences_old_owner_and_serializes_concurrent_writes_and_advances() {
    let server = TestServer::start().await;
    let instance_a = connect_client(&server.endpoint, "instance-a").await;
    let instance_b = connect_client(&server.endpoint, "instance-b").await;

    instance_a
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "shared-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(32),
            enforcement_mode: None,
        })
        .await
        .unwrap();
    for seq in 1..=3_u64 {
        instance_a
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "shared-prod",
                    1,
                    1,
                    seq,
                    vec![record_write("owner", &format!("r-{seq}"), 0, b"from-a")],
                    b"a".to_vec(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    // 实例 B 以 owner_epoch=2 接管，看到原 active_epoch=1 与 highest_recorded_seq=3。
    let taken = instance_b
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "shared-prod".to_string(),
            owner_epoch: 2,
            max_unacked_window: None,
            enforcement_mode: None,
        })
        .await
        .unwrap();
    assert_eq!(taken.owner_epoch, 2);
    assert_eq!(taken.active_epoch, 1);
    assert_eq!(taken.highest_recorded_seq, 3);

    // 旧实例 A 的一切控制与写入操作均被 owner_epoch 栅栏拒绝（ProducerFenced）。
    assert_remote_code(
        instance_a
            .open_producer_stream(OpenProducerStreamRequest {
                producer_id: "shared-prod".to_string(),
                owner_epoch: 1,
                max_unacked_window: None,
                enforcement_mode: None,
            })
            .await,
        wire::ErrorCode::ProducerFenced,
    );
    assert_remote_code(
        instance_a
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "shared-prod",
                    1,
                    1,
                    4,
                    vec![record_write("owner", "r-4", 0, b"stale-a")],
                    b"a".to_vec(),
                )
                .unwrap(),
            )
            .await,
        wire::ErrorCode::ProducerFenced,
    );
    assert_remote_code(
        instance_a
            .skip_producer_stream_seq(SkipProducerStreamSeqRequest {
                producer_id: "shared-prod".to_string(),
                owner_epoch: 1,
                epoch: 1,
                seq: 4,
                reason: "stale".to_string(),
            })
            .await,
        wire::ErrorCode::ProducerFenced,
    );
    assert_remote_code(
        instance_a
            .advance_producer_watermark(AdvanceProducerWatermarkRequest {
                producer_id: "shared-prod".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 0,
                new_w: 3,
            })
            .await,
        wire::ErrorCode::ProducerFenced,
    );
    assert_remote_code(
        instance_a
            .seal_producer_epoch(SealProducerEpochRequest {
                producer_id: "shared-prod".to_string(),
                owner_epoch: 1,
                epoch: 1,
                last_seq: 3,
            })
            .await,
        wire::ErrorCode::ProducerFenced,
    );

    // 并发写与推进竞争：在同一条流上并发执行多个 seq 写入与水位线推进，结果必须严格可线性化。
    let pool = DbProxyClientPool::connect(
        ClientConfig::new(&server.endpoint, TOKEN, "pool-b")
            .with_required_capability(PRODUCER_WATERMARK_CAPABILITY),
        2,
    )
    .await
    .unwrap();
    assert!(pool.supports_producer_watermark());

    let (w4, w5, adv3, late_retry_1) = tokio::join!(
        pool.write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "shared-prod",
                2,
                1,
                4,
                vec![record_write("owner", "r-4", 0, b"from-b")],
                b"b4".to_vec(),
            )
            .unwrap()
        ),
        pool.write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "shared-prod",
                2,
                1,
                5,
                vec![record_write("owner", "r-5", 0, b"from-b")],
                b"b5".to_vec(),
            )
            .unwrap()
        ),
        instance_b.advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "shared-prod".to_string(),
            owner_epoch: 2,
            epoch: 1,
            expected_w: 0,
            new_w: 3,
        }),
        instance_b.write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "shared-prod",
                2,
                1,
                1,
                vec![record_write("owner", "r-1", 0, b"from-a")],
                b"a".to_vec(),
            )
            .unwrap()
        ),
    );
    assert!(w4.is_ok());
    assert!(w5.is_ok());
    assert_eq!(adv3.unwrap().retired_through, 3);
    // 并发竞态下，seq=1 要么在推进前命中 Duplicate，要么在推进后命中 OperationExpired，二者皆严格安全。
    match late_retry_1 {
        Ok(ProducerMultiTransactionOutcome::Duplicate { .. }) => {}
        Err(ClientError::Remote(err)) if err.code == wire::ErrorCode::OperationExpired => {}
        other => panic!("unexpected concurrent race outcome for seq=1: {other:?}"),
    }

    server.stop().await;
}

#[tokio::test]
async fn dropped_reply_restart_between_advance_and_purge_and_purge_disable_red_line() {
    let server1 = TestServer::start().await;
    let client1 = connect_client(&server1.endpoint, "restart-client-1").await;

    client1
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "durable-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(32),
            enforcement_mode: None,
        })
        .await
        .unwrap();

    // 模拟“提交后丢回复”：客户端发出完整写入帧，服务端落盘后客户端不等回包直接断连。
    let dropped_req = ProducerMultiTransactionalWrite::new(
        "durable-prod",
        1,
        1,
        1,
        vec![record_write("dur", "k1", 0, b"committed-but-reply-lost")],
        b"lost-reply".to_vec(),
    )
    .unwrap();
    {
        let mut raw = TcpStream::connect(&server1.endpoint).await.unwrap();
        write_message(
            &mut raw,
            &wire::ClientFrame {
                body: Some(wire::client_frame::Body::Hello(wire::ClientHello {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                    auth_token: TOKEN.to_string(),
                    client_name: "drop-reply-sim".to_string(),
                    capabilities: vec![PRODUCER_WATERMARK_CAPABILITY.to_string()],
                    required_capabilities: vec![PRODUCER_WATERMARK_CAPABILITY.to_string()],
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let _ = read_message::<_, wire::ServerFrame>(&mut raw, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap();
        write_message(
            &mut raw,
            &wire::ClientFrame {
                body: Some(wire::client_frame::Body::Request(wire::RequestEnvelope {
                    rpc_id: 99,
                    body: Some(wire::request_envelope::Body::WriteProducerMultiTransaction(
                        (&dropped_req).into(),
                    )),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        // 等待落盘完成但不读取响应直接 drop 连接模拟网络回包丢失。
        for _ in 0..50 {
            if server1
                .backend
                .producer_result_count("default", "durable-prod")
                .await
                == 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    // 重投同身份与同摘要 -> 收到 Duplicate 并返回原结果，不二次执行！
    let recovered = client1
        .write_producer_multi_transaction(dropped_req.clone())
        .await
        .unwrap();
    assert!(matches!(
        recovered,
        ProducerMultiTransactionOutcome::Duplicate { ref result, .. } if result == b"lost-reply"
    ));

    // 继续写入 seq 2..=6，并推进水位线至 W = 4（尚未清扫）。
    for seq in 2..=6_u64 {
        client1
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "durable-prod",
                    1,
                    1,
                    seq,
                    vec![record_write("dur", &format!("k{seq}"), 0, b"payload")],
                    format!("r-{seq}").into_bytes(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    client1
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "durable-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 0,
            new_w: 4,
        })
        .await
        .unwrap();
    assert_eq!(
        server1
            .backend
            .producer_result_count("default", "durable-prod")
            .await,
        6
    );

    // 推进与清扫之间停机重启，导出并恢复持久状态到全新服务端实例。
    let durable_snapshot = server1.backend.snapshot_durable_state().await;
    drop(client1);
    server1.stop().await;

    let restored_backend = Arc::new(
        MemoryBackend::restore_from_durable_state(4, durable_snapshot)
            .await
            .unwrap(),
    );
    // 硬红线验证 1：关闭清扫开关只停止物理删除，绝不停止拒绝 <= W！
    restored_backend.set_producer_purge_enabled(false);
    let server2 = TestServer::start_with_backend(Arc::clone(&restored_backend)).await;
    let client2 = connect_client(&server2.endpoint, "restart-client-2").await;

    assert_eq!(
        restored_backend
            .purge_retired_producer_results(10)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        restored_backend
            .producer_result_count("default", "durable-prod")
            .await,
        6
    );
    // 即使清扫开关关闭且物理行仍在库中，<= W 仍必须持续返回 OPERATION_EXPIRED。
    assert_remote_code(
        client2
            .write_producer_multi_transaction(dropped_req.clone())
            .await,
        wire::ErrorCode::OperationExpired,
    );
    assert_remote_code(
        client2
            .get_producer_stream_result(GetProducerStreamResultRequest {
                producer_id: "durable-prod".to_string(),
                epoch: 1,
                seq: 4,
                owner_epoch: None,
            })
            .await,
        wire::ErrorCode::OperationExpired,
    );
    // 硬红线验证 2：已推进 W > 0 后禁止切回 observe_only！
    assert_remote_code(
        client2
            .open_producer_stream(OpenProducerStreamRequest {
                producer_id: "durable-prod".to_string(),
                owner_epoch: 2,
                max_unacked_window: None,
                enforcement_mode: Some(ProducerEnforcementMode::ObserveOnly),
            })
            .await,
        wire::ErrorCode::InvalidRequest,
    );

    // 窗口内 seq 5、6 在重启后依然可重放/查询。
    let r5 = client2
        .get_producer_stream_result(GetProducerStreamResultRequest {
            producer_id: "durable-prod".to_string(),
            epoch: 1,
            seq: 5,
            owner_epoch: None,
        })
        .await
        .unwrap()
        .expect("seq 5 above W must survive restart");
    assert!(matches!(
        r5.outcome,
        ProducerStreamResultOutcome::Applied { ref result, .. } if result == b"r-5"
    ));

    // 重新打开清扫开关，按 batch=2 有界分批清理并验证崩溃重入幂等。
    restored_backend.set_producer_purge_enabled(true);
    assert_eq!(
        restored_backend
            .purge_retired_producer_results(2)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        restored_backend
            .purge_retired_producer_results(2)
            .await
            .unwrap(),
        2
    );
    // 重入无副作用，未确认的 seq 5、6 绝不被删除。
    assert_eq!(
        restored_backend
            .purge_retired_producer_results(2)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        restored_backend
            .producer_result_count("default", "durable-prod")
            .await,
        2
    );
    // 物理删除后，迟到重试依然返回 OPERATION_EXPIRED（绝不会当成新操作重执行）。
    assert_remote_code(
        client2.write_producer_multi_transaction(dropped_req).await,
        wire::ErrorCode::OperationExpired,
    );

    server2.stop().await;
}

#[tokio::test]
async fn observe_only_rollout_records_predictions_without_purging_until_enforced() {
    let server = TestServer::start().await;
    let client = connect_client(&server.endpoint, "observe-only-client").await;

    // 使用小窗口 max_unacked_window = 3 验证灰度期突破首个窗口宽度绝不卡死。
    let opened = client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "canary-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(3),
            enforcement_mode: Some(ProducerEnforcementMode::ObserveOnly),
        })
        .await
        .unwrap();
    assert_eq!(
        opened.enforcement_mode,
        ProducerEnforcementMode::ObserveOnly
    );

    let mut req1 = None;
    for seq in 1..=3_u64 {
        let req = ProducerMultiTransactionalWrite::new(
            "canary-prod",
            1,
            1,
            seq,
            vec![record_write("canary", &format!("k{seq}"), 0, b"v1")],
            format!("c{seq}").into_bytes(),
        )
        .unwrap();
        if seq == 1 {
            req1 = Some(req.clone());
        }
        client.write_producer_multi_transaction(req).await.unwrap();
    }
    let req1 = req1.unwrap();

    // observe_only 下推进预测水位线到 3：只更新 observed_retired_through，不推进生效 retired_through。
    let adv3 = client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "canary-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 0,
            new_w: 3,
        })
        .await
        .unwrap();
    assert_eq!(adv3.retired_through, 0);
    assert_eq!(adv3.observed_retired_through, 3);
    assert!(adv3.advanced);

    // 突破首个窗口上限（seq 4..=6，高于初始 window=3）仍能持续写入并推进到 6，且 seq 10 超窗被拒。
    for seq in 4..=6_u64 {
        client
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "canary-prod",
                    1,
                    1,
                    seq,
                    vec![record_write("canary", &format!("k{seq}"), 0, b"v2")],
                    format!("c{seq}").into_bytes(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    let adv6 = client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "canary-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 3,
            new_w: 6,
        })
        .await
        .unwrap();
    assert_eq!(adv6.retired_through, 0);
    assert_eq!(adv6.observed_retired_through, 6);
    assert!(adv6.advanced);

    // 写入 seq 7，验证 GetResult(seq=8) 在窗口内返回 None，而 seq=10 (> 6 + 3) 在写/查/跳均超窗被拒。
    client
        .write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "canary-prod",
                1,
                1,
                7,
                vec![record_write("canary", "k7", 0, b"v7")],
                b"c7".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        client
            .get_producer_stream_result(GetProducerStreamResultRequest {
                producer_id: "canary-prod".to_string(),
                epoch: 1,
                seq: 8,
                owner_epoch: Some(1),
            })
            .await
            .unwrap()
            .is_none()
    );
    assert_remote_code(
        client
            .get_producer_stream_result(GetProducerStreamResultRequest {
                producer_id: "canary-prod".to_string(),
                epoch: 1,
                seq: 10,
                owner_epoch: Some(1),
            })
            .await,
        wire::ErrorCode::ProducerWindowExceeded,
    );
    assert_remote_code(
        client
            .write_producer_multi_transaction(
                ProducerMultiTransactionalWrite::new(
                    "canary-prod",
                    1,
                    1,
                    10,
                    vec![record_write("canary", "k10", 0, b"v10")],
                    b"c10".to_vec(),
                )
                .unwrap(),
            )
            .await,
        wire::ErrorCode::ProducerWindowExceeded,
    );
    let adv7 = client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "canary-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 6,
            new_w: 7,
        })
        .await
        .unwrap();
    assert_eq!(adv7.retired_through, 0);
    assert_eq!(adv7.observed_retired_through, 7);

    // observe_only 模式下清理器不得删除任何回执，7 条回执全部保留；未确认数按有效水位线归零。
    assert_eq!(
        server
            .backend
            .purge_retired_producer_results(100)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        server
            .backend
            .producer_result_count("default", "canary-prod")
            .await,
        7
    );
    let obs_stats =
        tiangz_dbproxy_server::DbProxyBackend::producer_watermark_stats(server.backend.as_ref())
            .await
            .unwrap();
    assert_eq!(obs_stats.total_unacked_results, 0);
    assert_eq!(obs_stats.max_unacked_window_width, 0);
    assert_eq!(obs_stats.purgeable_results, 0);
    assert_eq!(obs_stats.max_watermark_stall_ms, 0);

    // 迟到重试命中预测水位线：不拒绝而是回放 Duplicate，同时观测计数器 +1。
    let replay = client
        .write_producer_multi_transaction(req1.clone())
        .await
        .unwrap();
    assert!(matches!(
        replay,
        ProducerMultiTransactionOutcome::Duplicate { .. }
    ));
    let prom = server.metrics.prometheus("memory");
    assert!(
        prom.contains("dbproxy_producer_observed_expired_predictions_total 1\n"),
        "expected observed prediction metric = 1 in:\n{prom}"
    );

    // observe_only 禁止封存代次。
    assert_remote_code(
        client
            .seal_producer_epoch(SealProducerEpochRequest {
                producer_id: "canary-prod".to_string(),
                owner_epoch: 1,
                epoch: 1,
                last_seq: 7,
            })
            .await,
        wire::ErrorCode::InvalidRequest,
    );

    // 灰度确认后切入 Enforce：在同一事务锁下将已验证前缀 observed_retired_through=7 自动提升为 retired_through=7！
    let upgraded = client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "canary-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: None,
            enforcement_mode: Some(ProducerEnforcementMode::Enforce),
        })
        .await
        .unwrap();
    assert_eq!(upgraded.enforcement_mode, ProducerEnforcementMode::Enforce);
    assert_eq!(upgraded.retired_through, 7);
    assert_eq!(upgraded.observed_retired_through, 7);

    // 切入 Enforce 后 <= 7 立即生效 OPERATION_EXPIRED，不可回退 observe_only。
    assert_remote_code(
        client.write_producer_multi_transaction(req1).await,
        wire::ErrorCode::OperationExpired,
    );
    assert_remote_code(
        client
            .get_producer_stream_result(GetProducerStreamResultRequest {
                producer_id: "canary-prod".to_string(),
                epoch: 1,
                seq: 7,
                owner_epoch: Some(1),
            })
            .await,
        wire::ErrorCode::OperationExpired,
    );
    assert_remote_code(
        client
            .open_producer_stream(OpenProducerStreamRequest {
                producer_id: "canary-prod".to_string(),
                owner_epoch: 1,
                max_unacked_window: None,
                enforcement_mode: Some(ProducerEnforcementMode::ObserveOnly),
            })
            .await,
        wire::ErrorCode::InvalidRequest,
    );

    // 升级后旧参数重放 Advance(0 -> 7) 幂等返回 advanced=false，后续写入 seq=8 与 Advance(7 -> 8) 无缝衔接。
    let replay_adv = client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "canary-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 0,
            new_w: 7,
        })
        .await
        .unwrap();
    assert_eq!(replay_adv.retired_through, 7);
    assert!(!replay_adv.advanced);

    client
        .write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "canary-prod",
                1,
                1,
                8,
                vec![record_write("canary", "k8", 0, b"v8")],
                b"c8".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let adv8 = client
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "canary-prod".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 7,
            new_w: 8,
        })
        .await
        .unwrap();
    assert_eq!(adv8.retired_through, 8);
    assert!(adv8.advanced);
    assert_eq!(
        server
            .backend
            .purge_retired_producer_results(100)
            .await
            .unwrap(),
        8
    );

    server.stop().await;
}

#[tokio::test]
async fn legacy_entrypoints_reject_reserved_prefix_and_ttl_excludes_active_producer_receipts() {
    let server = TestServer::start().await;
    let client = connect_client(&server.endpoint, "legacy-guard").await;
    let reserved_op = format_producer_operation_id("guarded", 1, 1).unwrap();

    // 所有旧事务入口均明确拒绝保留前缀 `tz:ps:v1:`。
    assert_remote_code(
        client
            .apply_transaction(TransactionalWrite {
                operation_id: reserved_op.clone(),
                record: RecordKey::new("p", "1").unwrap(),
                schema: "p.v1".to_string(),
                schema_version: 1,
                expected_revision: Revision::ZERO,
                payload: b"a".to_vec(),
                result: b"r".to_vec(),
                updated_at_unix_ms: 1,
            })
            .await,
        wire::ErrorCode::InvalidRequest,
    );
    assert_remote_code(
        client
            .load_transaction(&reserved_op, &RecordKey::new("p", "1").unwrap())
            .await,
        wire::ErrorCode::InvalidRequest,
    );
    assert_remote_code(
        client
            .apply_multi_transaction(MultiRecordTransactionalWrite {
                operation_id: reserved_op.clone(),
                writes: vec![record_write("p", "1", 0, b"a")],
                result: b"r".to_vec(),
            })
            .await,
        wire::ErrorCode::InvalidRequest,
    );
    assert_remote_code(
        client
            .load_multi_transaction(&reserved_op, &[RecordKey::new("p", "1").unwrap()])
            .await,
        wire::ErrorCode::InvalidRequest,
    );
    assert_remote_code(
        client
            .commit_records(
                MultiRecordTransactionalWrite {
                    operation_id: reserved_op.clone(),
                    writes: vec![record_write("p", "1", 0, b"a")],
                    result: b"r".to_vec(),
                },
                CommitEffects::default(),
            )
            .await,
        wire::ErrorCode::InvalidRequest,
    );
    assert_remote_code(
        client
            .apply_trade_transaction(TradeTransaction {
                operation_id: reserved_op.clone(),
                transition: TradeTransition {
                    trade_id: "t-1".to_string(),
                    expected_version: Revision::ZERO,
                    expected_state: None,
                    next_state: TradeState::Proposed,
                    payload: b"t".to_vec(),
                    updated_at_unix_ms: 1,
                },
                writes: vec![record_write("p", "1", 0, b"a")],
                ledger_postings: Vec::new(),
                outbox_events: Vec::new(),
                result: b"r".to_vec(),
            })
            .await,
        wire::ErrorCode::InvalidRequest,
    );
    assert_remote_code(
        client.load_trade_transaction(&reserved_op, "t-1").await,
        wire::ErrorCode::InvalidRequest,
    );

    // 写入一条旧多记录事务和一条活跃水位线多记录事务，模拟原有按时间 TTL 退休任务。
    client
        .apply_multi_transaction(MultiRecordTransactionalWrite {
            operation_id: "legacy-multi-op-1".to_string(),
            writes: vec![record_write("legacy", "k1", 0, b"old")],
            result: b"old-res".to_vec(),
        })
        .await
        .unwrap();
    client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "guarded".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(16),
            enforcement_mode: None,
        })
        .await
        .unwrap();
    client
        .write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "guarded",
                1,
                1,
                1,
                vec![record_write("watermarked", "k1", 0, b"active")],
                b"active-res".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();

    // TTL 清理只退休 legacy-multi-op-1，绝不误删尚未过水位线的活跃流回执。
    let retired_legacy = server.backend.simulate_legacy_ttl_retirement().await;
    assert_eq!(retired_legacy, 1);
    assert_remote_code(
        client
            .load_multi_transaction(
                "legacy-multi-op-1",
                &[RecordKey::new("legacy", "k1").unwrap()],
            )
            .await,
        wire::ErrorCode::OperationExpired,
    );
    let still_active = client
        .get_producer_stream_result(GetProducerStreamResultRequest {
            producer_id: "guarded".to_string(),
            epoch: 1,
            seq: 1,
            owner_epoch: Some(1),
        })
        .await
        .unwrap()
        .expect("active producer stream receipt must not be retired by TTL");
    assert_eq!(still_active.operation_id, reserved_op);

    server.stop().await;
}

#[tokio::test]
async fn capability_negotiation_legacy_handshake_tenant_isolation_and_low_cardinality_metrics() {
    // 1. 后端禁用 producer_watermark_v1 能力时，握手强制要求与流请求均明确拒绝。
    let disabled_backend =
        Arc::new(MemoryBackend::with_producer_watermark_enabled(2, false).unwrap());
    let disabled_server = TestServer::start_with_backend(disabled_backend).await;

    let required_err = DbProxyClient::connect(
        ClientConfig::new(&disabled_server.endpoint, TOKEN, "require-cap")
            .with_required_capability(PRODUCER_WATERMARK_CAPABILITY),
    )
    .await;
    assert_remote_code(required_err, wire::ErrorCode::UnsupportedCapability);

    let optional_client = DbProxyClient::connect(ClientConfig::new(
        &disabled_server.endpoint,
        TOKEN,
        "optional-cap",
    ))
    .await
    .unwrap();
    assert!(!optional_client.supports_producer_watermark());
    assert_remote_code(
        optional_client
            .open_producer_stream(OpenProducerStreamRequest {
                producer_id: "blocked".to_string(),
                owner_epoch: 1,
                max_unacked_window: None,
                enforcement_mode: None,
            })
            .await,
        wire::ErrorCode::UnsupportedCapability,
    );
    // 绕过客户端本地校验直发原始 TCP 流请求，服务端同样返回 UnsupportedCapability。
    {
        let mut raw = TcpStream::connect(&disabled_server.endpoint).await.unwrap();
        write_message(
            &mut raw,
            &wire::ClientFrame {
                body: Some(wire::client_frame::Body::Hello(wire::ClientHello {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                    auth_token: TOKEN.to_string(),
                    client_name: "raw-bypass".to_string(),
                    capabilities: Vec::new(),
                    required_capabilities: Vec::new(),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let _ = read_message::<_, wire::ServerFrame>(&mut raw, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap();
        write_message(
            &mut raw,
            &wire::ClientFrame {
                body: Some(wire::client_frame::Body::Request(wire::RequestEnvelope {
                    rpc_id: 7,
                    body: Some(wire::request_envelope::Body::OpenProducerStream(
                        wire::OpenProducerStreamRequest {
                            producer_id: "bypass".to_string(),
                            owner_epoch: 1,
                            max_unacked_window: None,
                            enforcement_mode: None,
                        },
                    )),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let reply = read_message::<_, wire::ServerFrame>(&mut raw, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        let Some(wire::server_frame::Body::Response(resp)) = reply.body else {
            panic!("expected response frame");
        };
        assert_eq!(
            wire::ErrorCode::try_from(resp.error.unwrap().code).unwrap(),
            wire::ErrorCode::UnsupportedCapability
        );
    }
    disabled_server.stop().await;

    // 2. 多租户隔离 + v0.7.8 老指纹向后兼容 + 低基数 Prometheus 指标核验。
    let tenant_a_metrics = Arc::new(DbProxyMetrics::default());
    let tenant_b_metrics = Arc::new(DbProxyMetrics::default());
    let backend_a = Arc::new(MemoryBackend::new(2).unwrap());
    let backend_b = Arc::new(MemoryBackend::new(2).unwrap());
    let token_a = "tenant-alpha-secret-token-123456";
    let token_b = "tenant-bravo-secret-token-654321";
    let tenants = vec![
        TenantBackend::new(
            "tenant-alpha",
            token_a,
            backend_a.clone(),
            16,
            Arc::clone(&tenant_a_metrics),
        )
        .unwrap(),
        TenantBackend::new(
            "tenant-bravo",
            token_b,
            backend_b.clone(),
            16,
            Arc::clone(&tenant_b_metrics),
        )
        .unwrap(),
    ];
    let server = DbProxyServer::bind_tenants(
        ServerConfig::new(SocketAddr::from(([127, 0, 0, 1], 0)), token_a),
        tenants,
    )
    .await
    .unwrap();
    let endpoint = server.local_addr().unwrap().to_string();
    let (shutdown, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        server.serve(shutdown_rx).await.unwrap();
    });

    // 老客户端使用 v0.7.8 指纹且不声明能力仍可正常握手并执行既有 RPC。
    {
        let mut legacy = TcpStream::connect(&endpoint).await.unwrap();
        write_message(
            &mut legacy,
            &wire::ClientFrame {
                body: Some(wire::client_frame::Body::Hello(wire::ClientHello {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_fingerprint: PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2
                        .to_string(),
                    auth_token: token_a.to_string(),
                    client_name: "legacy-v078".to_string(),
                    capabilities: Vec::new(),
                    required_capabilities: Vec::new(),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let reply = read_message::<_, wire::ServerFrame>(&mut legacy, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        let Some(wire::server_frame::Body::Hello(hello)) = reply.body else {
            panic!("expected server hello");
        };
        assert!(hello.accepted);
        assert_eq!(
            hello.protocol_fingerprint,
            PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2
        );
    }

    let client_a = DbProxyClient::connect(
        ClientConfig::new(&endpoint, token_a, "alpha")
            .with_required_capability(PRODUCER_WATERMARK_CAPABILITY),
    )
    .await
    .unwrap();
    let client_b = DbProxyClient::connect(
        ClientConfig::new(&endpoint, token_b, "bravo")
            .with_required_capability(PRODUCER_WATERMARK_CAPABILITY),
    )
    .await
    .unwrap();

    // 两个租户使用同名 producer_id="same-producer"，状态互不干扰。
    client_a
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "same-producer-secret-id".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(8),
            enforcement_mode: None,
        })
        .await
        .unwrap();
    client_b
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "same-producer-secret-id".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(8),
            enforcement_mode: None,
        })
        .await
        .unwrap();

    client_a
        .write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "same-producer-secret-id",
                1,
                1,
                1,
                vec![record_write("tenant", "k1", 0, b"alpha")],
                b"alpha".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    client_a
        .advance_producer_watermark(AdvanceProducerWatermarkRequest {
            producer_id: "same-producer-secret-id".to_string(),
            owner_epoch: 1,
            epoch: 1,
            expected_w: 0,
            new_w: 1,
        })
        .await
        .unwrap();

    // 租户 A 的 seq=1 已过期，但租户 B 的同名流 seq=1 仍可首次写入成功。
    assert_remote_code(
        client_a
            .get_producer_stream_result(GetProducerStreamResultRequest {
                producer_id: "same-producer-secret-id".to_string(),
                epoch: 1,
                seq: 1,
                owner_epoch: None,
            })
            .await,
        wire::ErrorCode::OperationExpired,
    );
    let b_applied = client_b
        .write_producer_multi_transaction(
            ProducerMultiTransactionalWrite::new(
                "same-producer-secret-id",
                1,
                1,
                1,
                vec![record_write("tenant", "k1", 0, b"bravo")],
                b"bravo".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(
        b_applied,
        ProducerMultiTransactionOutcome::Applied { .. }
    ));

    // 低基数 Prometheus 指标核验：存在聚合指标且严禁出现任何 producer_id 或 operation_id。
    let stats_a =
        tiangz_dbproxy_server::DbProxyBackend::producer_watermark_stats(backend_a.as_ref())
            .await
            .unwrap();
    assert_eq!(stats_a.stream_count, 1);
    assert_eq!(stats_a.purgeable_results, 1);
    tenant_a_metrics.producer_watermark_stats_updated(stats_a);
    let prom_a = tenant_a_metrics.prometheus("memory");
    assert!(prom_a.contains("dbproxy_producer_streams_active 1\n"));
    assert!(prom_a.contains("dbproxy_producer_purgeable_results 1\n"));
    assert!(prom_a.contains("dbproxy_producer_expired_rejections_total 1\n"));
    assert!(
        !prom_a.contains("same-producer-secret-id"),
        "Prometheus metrics must never leak producer_id"
    );
    assert!(
        !prom_a.contains("tz:ps:v1:"),
        "Prometheus metrics must never leak operation_id"
    );

    let _ = shutdown.send(true);
    task.await.unwrap();

    // 3. 故障切换：首选端点未启用 producer_watermark_v1 时自动回退到具备能力的备选端点；
    // 非法 required_capabilities 在建连前即被本地拒绝。
    let invalid_cap_err = DbProxyClient::connect(
        ClientConfig::new("127.0.0.1:1", TOKEN, "bad-cap").with_required_capability("bad\0cap"),
    )
    .await;
    match invalid_cap_err {
        Err(ClientError::Protocol(_)) => {}
        Ok(_) => panic!("invalid required_capabilities must fail before dialing, got Ok"),
        Err(other) => {
            panic!("invalid required_capabilities must fail with Protocol, got {other:?}")
        }
    }

    let primary_disabled = TestServer::start_with_backend(Arc::new(
        MemoryBackend::with_producer_watermark_enabled(2, false).unwrap(),
    ))
    .await;
    let secondary_enabled = TestServer::start().await;
    let failover_client = DbProxyClient::connect(
        ClientConfig::new(&primary_disabled.endpoint, TOKEN, "cap-failover")
            .with_endpoints([secondary_enabled.endpoint.clone()])
            .with_required_capability(PRODUCER_WATERMARK_CAPABILITY),
    )
    .await
    .unwrap();
    assert!(failover_client.supports_producer_watermark());
    let opened = failover_client
        .open_producer_stream(OpenProducerStreamRequest {
            producer_id: "failover-prod".to_string(),
            owner_epoch: 1,
            max_unacked_window: Some(8),
            enforcement_mode: None,
        })
        .await
        .unwrap();
    assert_eq!(opened.active_epoch, 1);
    secondary_enabled.stop().await;
    primary_disabled.stop().await;
}

#[tokio::test]
async fn shared_backend_multi_tenant_same_operation_id_isolation_and_stall_metric() {
    use tiangz_dbproxy_server::DbProxyBackend;

    // 直接在同一存储实例上以双 tenant_id 调用（bind_tenants 按安全隔离策略禁止租户共享后端对象），
    // 验证双租户同名 (producer_id, epoch, seq) 互不冲突、租户 A 清理后不误删租户 B 仍活跃的 claim，
    // 以及水位线停滞时长低基数聚合指标。
    let shared_backend = MemoryBackend::new(4).unwrap();
    let metrics = DbProxyMetrics::default();

    for tenant in ["tenant-a", "tenant-b"] {
        shared_backend
            .open_producer_stream(
                tenant,
                OpenProducerStreamRequest {
                    producer_id: "same-stream".to_string(),
                    owner_epoch: 1,
                    max_unacked_window: Some(8),
                    enforcement_mode: None,
                },
            )
            .await
            .unwrap();
    }

    let req_a = ProducerMultiTransactionalWrite::new(
        "same-stream",
        1,
        1,
        1,
        vec![record_write("ns-a", "k1", 0, b"val-a")],
        b"res-a".to_vec(),
    )
    .unwrap();
    let req_b = ProducerMultiTransactionalWrite::new(
        "same-stream",
        1,
        1,
        1,
        vec![record_write("ns-b", "k1", 0, b"val-b")],
        b"res-b".to_vec(),
    )
    .unwrap();
    let shared_op_id = req_a.operation_id().unwrap();
    assert_eq!(shared_op_id, req_b.operation_id().unwrap());

    let (out_a, _) = shared_backend
        .write_producer_multi_transaction("tenant-a", req_a)
        .await
        .unwrap();
    assert!(matches!(
        out_a,
        ProducerMultiTransactionOutcome::Applied { .. }
    ));
    let (out_b, _) = shared_backend
        .write_producer_multi_transaction("tenant-b", req_b.clone())
        .await
        .unwrap();
    assert!(matches!(
        out_b,
        ProducerMultiTransactionOutcome::Applied { .. }
    ));
    assert!(shared_backend.has_operation_claim(&shared_op_id).await);

    // 等待一小段停滞窗口，确认低基数聚合停滞时长指标 > 0 且不泄漏 ID。
    tokio::time::sleep(Duration::from_millis(20)).await;
    let stats_active = shared_backend.producer_watermark_stats().await.unwrap();
    assert_eq!(stats_active.stream_count, 2);
    assert_eq!(stats_active.total_unacked_results, 2);
    assert_eq!(stats_active.max_unacked_window_width, 1);
    assert!(
        stats_active.max_watermark_stall_ms >= 10,
        "expected non-zero stall duration, got {}ms",
        stats_active.max_watermark_stall_ms
    );
    metrics.producer_watermark_stats_updated(stats_active);
    let prom_active = metrics.prometheus("memory");
    assert!(
        prom_active.contains("dbproxy_producer_max_watermark_stall_seconds "),
        "missing stall metric in:\n{prom_active}"
    );
    assert!(
        !prom_active.contains("dbproxy_producer_max_watermark_stall_seconds 0.000\n"),
        "expected stall metric > 0.000 in:\n{prom_active}"
    );
    assert!(!prom_active.contains("same-stream"));
    assert!(!prom_active.contains("tz:ps:v1:"));

    // 租户 A 推进并清理，租户 B 保持活跃；清理仅删租户 A 且必须保留共享 claim。
    shared_backend
        .advance_producer_watermark(
            "tenant-a",
            AdvanceProducerWatermarkRequest {
                producer_id: "same-stream".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 0,
                new_w: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        shared_backend
            .purge_retired_producer_results(10)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        shared_backend
            .producer_result_count("tenant-a", "same-stream")
            .await,
        0
    );
    assert_eq!(
        shared_backend
            .producer_result_count("tenant-b", "same-stream")
            .await,
        1
    );
    assert!(
        shared_backend.has_operation_claim(&shared_op_id).await,
        "purging tenant-a must not delete operation claim still held by active tenant-b"
    );
    let (dup_b, _) = shared_backend
        .write_producer_multi_transaction("tenant-b", req_b)
        .await
        .unwrap();
    assert!(matches!(
        dup_b,
        ProducerMultiTransactionOutcome::Duplicate { ref result, .. } if result == b"res-b"
    ));
    let (got_b, _) = shared_backend
        .get_producer_stream_result(
            "tenant-b",
            GetProducerStreamResultRequest {
                producer_id: "same-stream".to_string(),
                epoch: 1,
                seq: 1,
                owner_epoch: Some(1),
            },
        )
        .await
        .unwrap();
    assert!(got_b.is_some());

    // 租户 B 推进并清理后，两个租户均清零、claim 释放且停滞时长归零。
    shared_backend
        .advance_producer_watermark(
            "tenant-b",
            AdvanceProducerWatermarkRequest {
                producer_id: "same-stream".to_string(),
                owner_epoch: 1,
                epoch: 1,
                expected_w: 0,
                new_w: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        shared_backend
            .purge_retired_producer_results(10)
            .await
            .unwrap(),
        1
    );
    assert!(!shared_backend.has_operation_claim(&shared_op_id).await);
    let stats_idle = shared_backend.producer_watermark_stats().await.unwrap();
    assert_eq!(stats_idle.total_unacked_results, 0);
    assert_eq!(stats_idle.max_watermark_stall_ms, 0);
}
