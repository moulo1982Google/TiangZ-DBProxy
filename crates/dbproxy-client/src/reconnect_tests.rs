use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{net::TcpListener, task::JoinSet};

#[derive(Default)]
struct CandidateObserver(std::sync::Mutex<Vec<(usize, ClientConnectionOutcome)>>);

impl ClientObserver for CandidateObserver {
    fn connection_attempt(&self, index: usize, _: Duration, outcome: ClientConnectionOutcome) {
        self.0.lock().unwrap().push((index, outcome));
    }
    fn endpoint_failover(&self, _: usize, _: usize) {}
    fn request_attempt(&self, _: usize, _: &'static str, _: Duration, _: ClientRequestOutcome) {}
}

#[derive(Clone, Copy)]
enum CandidateBehavior {
    Healthy,
    Denied(wire::ErrorCode),
    WrongFingerprint,
    MissingCapability,
    BusinessDenied,
}

struct CandidateServer {
    endpoint: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for CandidateServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl CandidateServer {
    async fn new(behavior: CandidateBehavior) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let frame = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                frame.body,
                Some(wire::client_frame::Body::Hello(_))
            ));
            let rejection = match behavior {
                CandidateBehavior::Denied(code) => Some(code),
                _ => None,
            };
            write_message(
                &mut stream,
                &wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                        protocol_version: PROTOCOL_VERSION,
                        protocol_fingerprint: if matches!(
                            behavior,
                            CandidateBehavior::WrongFingerprint
                        ) {
                            "wrong".into()
                        } else {
                            PROTOCOL_FINGERPRINT.into()
                        },
                        supports_outbox_relay: !matches!(
                            behavior,
                            CandidateBehavior::MissingCapability
                        ),
                        accepted: rejection.is_none(),
                        error: rejection.map(|code| wire::RpcError {
                            code: code as i32,
                            message: "candidate refused handshake".into(),
                            ..Default::default()
                        }),
                        capabilities: Vec::new(),
                    })),
                },
                DEFAULT_MAX_FRAME_BYTES,
            )
            .await
            .unwrap();
            if !matches!(
                behavior,
                CandidateBehavior::Healthy | CandidateBehavior::BusinessDenied
            ) {
                return;
            }
            while let Ok(Some(frame)) =
                read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES).await
            {
                let Some(wire::client_frame::Body::Request(request)) = frame.body else {
                    panic!("expected request")
                };
                let error =
                    matches!(behavior, CandidateBehavior::BusinessDenied).then(|| wire::RpcError {
                        code: wire::ErrorCode::Unauthorized as i32,
                        message: "business rejected".into(),
                        ..Default::default()
                    });
                if write_message(
                    &mut stream,
                    &wire::ServerFrame {
                        body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                            rpc_id: request.rpc_id,
                            error,
                            body: Some(wire::response_envelope::Body::LoadSnapshot(
                                wire::LoadSnapshotResponse { snapshot: None },
                            )),
                        })),
                    },
                    DEFAULT_MAX_FRAME_BYTES,
                )
                .await
                .is_err()
                {
                    return;
                }
            }
        });
        Self { endpoint, task }
    }
}

fn rejected_behaviors() -> [CandidateBehavior; 4] {
    [
        CandidateBehavior::Denied(wire::ErrorCode::Unauthorized),
        CandidateBehavior::Denied(wire::ErrorCode::ProtocolMismatch),
        CandidateBehavior::WrongFingerprint,
        CandidateBehavior::MissingCapability,
    ]
}

// A bound, non-listening socket reserves the port without accepting connections.
fn unavailable() -> (tokio::net::TcpSocket, String) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let endpoint = socket.local_addr().unwrap().to_string();
    (socket, endpoint)
}

fn candidate_config(endpoints: Vec<String>, observer: Arc<CandidateObserver>) -> ClientConfig {
    let mut config = ClientConfig::new(&endpoints[0], "candidate-test-token", "candidate-test")
        .with_endpoints(endpoints)
        .with_observer(observer);
    config.connect_timeout = Duration::from_secs(1);
    config.request_timeout = Duration::from_secs(1);
    config
}

#[tokio::test]
async fn initial_connect_skips_handshake_rejections_and_preserves_observations() {
    for behavior in rejected_behaviors() {
        let (_reserved, a) = unavailable();
        let b = CandidateServer::new(behavior).await;
        let c = CandidateServer::new(CandidateBehavior::Healthy).await;
        let observer = Arc::new(CandidateObserver::default());
        let client = DbProxyClient::connect(candidate_config(
            vec![a, b.endpoint.clone(), c.endpoint.clone()],
            observer.clone(),
        ))
        .await
        .unwrap();
        assert!(
            client
                .load(&RecordKey::new("test", "initial").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        let attempts = observer.0.lock().unwrap();
        assert_eq!(attempts.len(), 3);
        assert!(matches!(
            attempts[0].1,
            ClientConnectionOutcome::Unavailable | ClientConnectionOutcome::Timeout
        ));
        assert_eq!(attempts[1], (1, ClientConnectionOutcome::Rejected));
        assert_eq!(attempts[2], (2, ClientConnectionOutcome::Connected));
    }
}

#[tokio::test]
async fn reconnect_skips_handshake_rejections_after_original_endpoint_closes() {
    for behavior in rejected_behaviors() {
        let a = CandidateServer::new(CandidateBehavior::Healthy).await;
        let b = CandidateServer::new(behavior).await;
        let c = CandidateServer::new(CandidateBehavior::Healthy).await;
        let observer = Arc::new(CandidateObserver::default());
        let client = DbProxyClient::connect(candidate_config(
            vec![a.endpoint.clone(), b.endpoint.clone(), c.endpoint.clone()],
            observer.clone(),
        ))
        .await
        .unwrap();
        a.task.abort();
        // Await cancellation so the original connection is definitively closed.
        while !a.task.is_finished() {
            tokio::task::yield_now().await;
        }
        assert!(
            client
                .load(&RecordKey::new("test", "reconnect").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            *observer.0.lock().unwrap(),
            vec![
                (0, ClientConnectionOutcome::Connected),
                (1, ClientConnectionOutcome::Rejected),
                (2, ClientConnectionOutcome::Connected)
            ]
        );
    }
}

#[tokio::test]
async fn candidate_loops_fail_immediately_on_local_configuration_errors() {
    let (_reserved, endpoint) = unavailable();
    for invalid in 0..3 {
        let observer = Arc::new(CandidateObserver::default());
        let mut config = candidate_config(
            vec![endpoint.clone(), "127.0.0.1:1".into()],
            observer.clone(),
        );
        match invalid {
            0 => config.auth_token.clear(),
            1 => config.client_name.clear(),
            _ => config.max_frame_bytes = 0,
        }
        assert!(matches!(
            DbProxyClient::connect(config).await,
            Err(ClientError::InvalidConfig(_))
        ));
        assert_eq!(observer.0.lock().unwrap().len(), 1);

        let server = CandidateServer::new(CandidateBehavior::Healthy).await;
        let mut client = DbProxyClient::connect(candidate_config(
            vec![server.endpoint.clone(), endpoint.clone()],
            observer.clone(),
        ))
        .await
        .unwrap();
        observer.0.lock().unwrap().clear();
        match invalid {
            0 => client.config.auth_token.clear(),
            1 => client.config.client_name.clear(),
            _ => client.config.max_frame_bytes = 0,
        }
        client.current().shared.mark_unusable();
        let deadline = tokio::time::Instant::now() + client.config.request_timeout;
        assert!(matches!(
            client.reconnect_next(deadline).await,
            Err(ClientError::InvalidConfig(_))
        ));
        assert_eq!(observer.0.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn exhausted_candidates_preserve_the_handshake_rejection_in_both_loops() {
    for reconnect in [false, true] {
        let (_reserved_a, a) = unavailable();
        let b =
            CandidateServer::new(CandidateBehavior::Denied(wire::ErrorCode::Unauthorized)).await;
        let (_reserved_c, c) = unavailable();
        let observer = Arc::new(CandidateObserver::default());
        let config = candidate_config(vec![a, b.endpoint.clone(), c], observer.clone());
        let error = if reconnect {
            let server = CandidateServer::new(CandidateBehavior::Healthy).await;
            let mut client = DbProxyClient::connect(ClientConfig::new(
                &server.endpoint,
                "candidate-test-token",
                "test",
            ))
            .await
            .unwrap();
            client.config = config;
            {
                let mut slot = client.connection.write().unwrap();
                let connection = Arc::get_mut(&mut slot).expect("no request holds the connection");
                connection.endpoint_index = 2;
                connection.shared.mark_unusable();
            }
            client.next_candidate.store(0, Ordering::Release);
            let deadline = tokio::time::Instant::now() + client.config.request_timeout;
            client.reconnect_next(deadline).await.err().unwrap()
        } else {
            DbProxyClient::connect(config).await.err().unwrap()
        };
        assert!(
            matches!(error, ClientError::Remote(RemoteError { code: wire::ErrorCode::Unauthorized, ref message, .. }) if message == "candidate refused handshake")
        );
        assert_eq!(observer.0.lock().unwrap().len(), 3);
    }
}

#[tokio::test]
async fn business_remote_errors_do_not_switch_endpoints() {
    let a = CandidateServer::new(CandidateBehavior::BusinessDenied).await;
    let b = CandidateServer::new(CandidateBehavior::Healthy).await;
    let observer = Arc::new(CandidateObserver::default());
    let client = DbProxyClient::connect(candidate_config(
        vec![a.endpoint.clone(), b.endpoint.clone()],
        observer.clone(),
    ))
    .await
    .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            client
                .load(&RecordKey::new("test", "business").unwrap())
                .await,
            Err(ClientError::Remote(RemoteError {
                code: wire::ErrorCode::Unauthorized,
                ..
            }))
        ));
    }
    assert_eq!(
        *observer.0.lock().unwrap(),
        vec![(0, ClientConnectionOutcome::Connected)]
    );
}

#[tokio::test]
async fn concurrent_recovery_reuses_the_repaired_connection_and_allows_later_failures() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    let server = tokio::spawn(async move {
        let mut peers = JoinSet::new();
        loop {
            tokio::select! {
                connection = listener.accept() => {
                    let (mut stream, _) = connection.unwrap();
                    accepted.fetch_add(1, Ordering::SeqCst);
                    peers.spawn(async move {
                        let hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                            .await.unwrap().unwrap();
                        assert!(matches!(hello.body, Some(wire::client_frame::Body::Hello(_))));
                        write_message(&mut stream, &wire::ServerFrame {
                            body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                                protocol_version: PROTOCOL_VERSION,
                                protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                                supports_outbox_relay: true, accepted: true, error: None, capabilities: Vec::new(),
                            })),
                        }, DEFAULT_MAX_FRAME_BYTES).await.unwrap();
                        while let Some(frame) = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                            .await.unwrap() {
                            let Some(wire::client_frame::Body::Request(request)) = frame.body else {
                                panic!("expected a request after handshake");
                            };
                            assert!(matches!(request.body, Some(wire::request_envelope::Body::LoadSnapshot(_))));
                            write_message(&mut stream, &wire::ServerFrame {
                                body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                                    rpc_id: request.rpc_id, error: None,
                                    body: Some(wire::response_envelope::Body::LoadSnapshot(wire::LoadSnapshotResponse {
                                        snapshot: None,
                                    })),
                                })),
                            }, DEFAULT_MAX_FRAME_BYTES).await.unwrap();
                        }
                    });
                }
                Some(result) = peers.join_next(), if !peers.is_empty() => { result.unwrap(); }
            }
        }
    });
    let outcome = timeout(Duration::from_secs(10), async {
        let client = DbProxyClient::connect(ClientConfig::new(
            endpoint,
            "test-reconnect-token",
            "reconnect-test",
        ))
        .await
        .unwrap();
        let record = RecordKey::new("test", "reconnect").unwrap();
        assert!(client.load(&record).await.unwrap().is_none());
        for generation in 1..=2 {
            // All callers have observed the same unusable connection. Later callers must
            // not replace the successful repair made by the first one.
            client.current().shared.mark_unusable();
            let mut callers = JoinSet::new();
            for _ in 0..8 {
                let client = client.clone();
                callers.spawn(async move {
                    let deadline = tokio::time::Instant::now() + client.config.request_timeout;
                    client.reconnect_next(deadline).await
                });
            }
            while let Some(result) = callers.join_next().await {
                result.unwrap().unwrap();
            }
            assert_eq!(
                connections.load(Ordering::SeqCst),
                generation + 1,
                "one reconnect per failed generation, not per waiting caller"
            );
            assert!(client.load(&record).await.unwrap().is_none());
        }
    })
    .await;
    server.abort();
    outcome.expect("reconnect regression must finish within its deadline");
}

#[tokio::test]
async fn reconnect_advances_past_hung_candidate_to_healthy_endpoint() {
    let a = CandidateServer::new(CandidateBehavior::Healthy).await;
    let hung_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b_endpoint = hung_listener.local_addr().unwrap().to_string();
    let b_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = hung_listener.accept().await {
            held.push(stream);
        }
    });
    let c = CandidateServer::new(CandidateBehavior::Healthy).await;
    let observer = Arc::new(CandidateObserver::default());
    let mut config = candidate_config(
        vec![a.endpoint.clone(), b_endpoint, c.endpoint.clone()],
        observer.clone(),
    );
    // connect_timeout exceeds request_timeout on purpose: M4 requires splitting
    // the remaining budget across candidates so hung B cannot starve C.
    config.connect_timeout = Duration::from_secs(5);
    config.request_timeout = Duration::from_millis(600);
    let client = DbProxyClient::connect(config).await.unwrap();
    a.task.abort();
    while !a.task.is_finished() {
        tokio::task::yield_now().await;
    }

    let result = timeout(
        Duration::from_secs(2),
        client.load(&RecordKey::new("test", "m4-hung-b").unwrap()),
    )
    .await
    .expect("failover past hung candidate must finish within request budget");
    assert!(result.unwrap().is_none());
    let attempts = observer.0.lock().unwrap().clone();
    assert_eq!(attempts[0], (0, ClientConnectionOutcome::Connected));
    assert_eq!(attempts[1], (1, ClientConnectionOutcome::Timeout));
    assert_eq!(attempts[2], (2, ClientConnectionOutcome::Connected));
    b_task.abort();
}

#[tokio::test]
async fn handshake_rejection_on_fallback_does_not_mask_unknown_write_outcome() {
    let a_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_endpoint = a_listener.local_addr().unwrap().to_string();
    let a_task = tokio::spawn(async move {
        let (mut stream, _) = a_listener.accept().await.unwrap();
        let _hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        write_message(
            &mut stream,
            &wire::ServerFrame {
                body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                    supports_outbox_relay: true,
                    accepted: true,
                    error: None,
                    capabilities: Vec::new(),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        // Read the SaveSnapshot request so the client definitely sent bytes, then drop TCP.
        let _req = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        drop(stream);
        // Accept any wrap-around reconnect immediately and close it so Windows SYN-retry
        // latency never turns the reconnect attempt into RequestTimeout before M5 triggers.
        if let Ok((second, _)) = a_listener.accept().await {
            drop(second);
        }
    });
    let b = CandidateServer::new(CandidateBehavior::Denied(wire::ErrorCode::Unauthorized)).await;
    let observer = Arc::new(CandidateObserver::default());
    let client = DbProxyClient::connect(candidate_config(
        vec![a_endpoint, b.endpoint.clone()],
        observer.clone(),
    ))
    .await
    .unwrap();

    let write = SnapshotWrite {
        request_id: "m5-write-unknown".to_string(),
        record: RecordKey::new("test", "m5").unwrap(),
        schema: "test.snapshot".to_string(),
        schema_version: 1,
        payload: b"hello".to_vec(),
        expected_revision: Some(Revision::ZERO),
        updated_at_unix_ms: 1,
    };
    let error = client.save(write).await.unwrap_err();
    assert!(
        matches!(error, ClientError::ConnectionClosed),
        "must preserve unknown write transport error instead of masking with candidate Unauthorized: {error:?}"
    );
    a_task.abort();
}

#[tokio::test]
async fn oversized_local_frame_rejects_without_marking_connection_unusable() {
    let a = CandidateServer::new(CandidateBehavior::Healthy).await;
    let observer = Arc::new(CandidateObserver::default());
    let mut config = candidate_config(vec![a.endpoint.clone()], observer.clone());
    config.max_frame_bytes = 512;
    let client = DbProxyClient::connect(config).await.unwrap();
    let oversized = SnapshotWrite {
        request_id: "l7-oversized".to_string(),
        record: RecordKey::new("test", "l7").unwrap(),
        schema: "test.snapshot".to_string(),
        schema_version: 1,
        payload: vec![7u8; 1024],
        expected_revision: Some(Revision::ZERO),
        updated_at_unix_ms: 1,
    };
    let err = client.save(oversized).await.unwrap_err();
    assert!(matches!(
        err,
        ClientError::Protocol(ProtocolError::InvalidFrameLength { .. })
    ));
    assert!(
        client.current().shared.usable(),
        "local frame size rejection before writing must keep the connection usable"
    );
    assert!(
        client
            .load(&RecordKey::new("test", "l7-followup").unwrap())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(observer.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn load_rejects_mismatched_snapshot_record_identity() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        write_message(
            &mut stream,
            &wire::ServerFrame {
                body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                    supports_outbox_relay: true,
                    accepted: true,
                    error: None,
                    capabilities: Vec::new(),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let frame = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        let Some(wire::client_frame::Body::Request(request)) = frame.body else {
            panic!("expected request");
        };
        write_message(
            &mut stream,
            &wire::ServerFrame {
                body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                    rpc_id: request.rpc_id,
                    error: None,
                    body: Some(wire::response_envelope::Body::LoadSnapshot(
                        wire::LoadSnapshotResponse {
                            snapshot: Some(wire::SnapshotEnvelope {
                                record: Some(wire::RecordKey {
                                    namespace: "player".to_string(),
                                    key: "wrong-player".to_string(),
                                }),
                                schema: "player".to_string(),
                                schema_version: 1,
                                revision: 1,
                                payload: b"oops".to_vec(),
                                updated_at_unix_ms: 1,
                            }),
                        },
                    )),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
    });
    let client = DbProxyClient::connect(ClientConfig::new(
        endpoint,
        "candidate-test-token",
        "m13-test",
    ))
    .await
    .unwrap();
    let err = client
        .load(&RecordKey::new("player", "expected-player").unwrap())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ClientError::UnexpectedResponse("load snapshot identity mismatch")
    ));
    server.abort();
}

#[tokio::test]
async fn sent_write_preserves_unknown_outcome_when_all_fallbacks_timeout_or_refuse() {
    for timeout_fallback in [true, false] {
        let a_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a_endpoint = a_listener.local_addr().unwrap().to_string();
        let a_task = tokio::spawn(async move {
            let (mut stream, _) = a_listener.accept().await.unwrap();
            let _hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            write_message(
                &mut stream,
                &wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                        protocol_version: PROTOCOL_VERSION,
                        protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                        supports_outbox_relay: true,
                        accepted: true,
                        error: None,
                        capabilities: Vec::new(),
                    })),
                },
                DEFAULT_MAX_FRAME_BYTES,
            )
            .await
            .unwrap();
            let _req = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            drop(stream);
            if let Ok((second, _)) = a_listener.accept().await {
                if timeout_fallback {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                drop(second);
            }
        });
        let b_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b_endpoint = b_listener.local_addr().unwrap().to_string();
        let b_task = tokio::spawn(async move {
            if let Ok((stream, _)) = b_listener.accept().await {
                if timeout_fallback {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                drop(stream);
            }
        });

        let observer = Arc::new(CandidateObserver::default());
        let mut config = candidate_config(vec![a_endpoint, b_endpoint], observer);
        config.connect_timeout = Duration::from_millis(80);
        config.request_timeout = Duration::from_secs(2);
        let client = DbProxyClient::connect(config).await.unwrap();

        let write = SnapshotWrite {
            request_id: format!("sent-write-fallback-{timeout_fallback}"),
            record: RecordKey::new("test", "unknown-outcome").unwrap(),
            schema: "test.snapshot".to_string(),
            schema_version: 1,
            payload: b"hello".to_vec(),
            expected_revision: Some(Revision::ZERO),
            updated_at_unix_ms: 1,
        };
        let error = client.save(write).await.unwrap_err();
        assert!(
            matches!(
                error,
                ClientError::ConnectionClosed | ClientError::RequestTimeout
            ),
            "already-sent write must preserve unknown outcome, never ConnectTimeout/Unauthorized (timeout_fallback={timeout_fallback}): {error:?}"
        );
        a_task.abort();
        b_task.abort();
    }
}

#[tokio::test]
async fn save_and_save_multi_reject_invalid_disposition_zero_revision_and_mismatched_revision() {
    let cases = [
        (
            wire::WriteDisposition::Unspecified as i32,
            1u64,
            Some(Revision::ZERO),
            "save returned an invalid disposition",
        ),
        (
            99i32,
            1u64,
            Some(Revision::ZERO),
            "save returned an invalid disposition",
        ),
        (
            wire::WriteDisposition::Applied as i32,
            0u64,
            None,
            "save returned a zero revision",
        ),
        (
            wire::WriteDisposition::Applied as i32,
            5u64,
            Some(Revision(2)),
            "save returned an unexpected revision",
        ),
        (
            wire::WriteDisposition::Duplicate as i32,
            2u64,
            Some(Revision(2)),
            "save returned an unexpected revision",
        ),
    ];

    for (disposition, revision, expected_revision, expected_msg) in cases {
        for batch in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let _hello =
                    read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                        .await
                        .unwrap()
                        .unwrap();
                write_message(
                    &mut stream,
                    &wire::ServerFrame {
                        body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                            protocol_version: PROTOCOL_VERSION,
                            protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                            supports_outbox_relay: true,
                            accepted: true,
                            error: None,
                            capabilities: Vec::new(),
                        })),
                    },
                    DEFAULT_MAX_FRAME_BYTES,
                )
                .await
                .unwrap();
                let frame =
                    read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                        .await
                        .unwrap()
                        .unwrap();
                let Some(wire::client_frame::Body::Request(request)) = frame.body else {
                    panic!("expected request");
                };
                let body = if batch {
                    wire::response_envelope::Body::SaveMultiSnapshot(
                        wire::SaveMultiSnapshotResponse {
                            entries: vec![wire::SaveMultiSnapshotEntry {
                                result: Some(wire::SaveSnapshotResponse {
                                    disposition,
                                    revision,
                                }),
                                error: None,
                            }],
                        },
                    )
                } else {
                    wire::response_envelope::Body::SaveSnapshot(wire::SaveSnapshotResponse {
                        disposition,
                        revision,
                    })
                };
                write_message(
                    &mut stream,
                    &wire::ServerFrame {
                        body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                            rpc_id: request.rpc_id,
                            error: None,
                            body: Some(body),
                        })),
                    },
                    DEFAULT_MAX_FRAME_BYTES,
                )
                .await
                .unwrap();
            });

            let client = DbProxyClient::connect(ClientConfig::new(
                endpoint,
                "candidate-test-token",
                "m13-save-test",
            ))
            .await
            .unwrap();
            let write = SnapshotWrite {
                request_id: "m13-save".to_string(),
                record: RecordKey::new("player", "p1").unwrap(),
                schema: "player".to_string(),
                schema_version: 1,
                payload: b"ok".to_vec(),
                expected_revision,
                updated_at_unix_ms: 1,
            };
            let err = if batch {
                client.save_multi(&[write]).await.unwrap_err()
            } else {
                client.save(write).await.unwrap_err()
            };
            assert!(
                matches!(err, ClientError::UnexpectedResponse(msg) if msg == expected_msg),
                "batch={batch} disposition={disposition} revision={revision} expected={expected_revision:?}: got {err:?}"
            );
            server.abort();
        }
    }
}

#[tokio::test]
async fn two_candidate_failover_recovers_on_primary_when_secondary_hangs_handshake() {
    let a_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_endpoint = a_listener.local_addr().unwrap().to_string();
    let a_task = tokio::spawn(async move {
        // First connection succeeds handshake, reads one request, then drops TCP.
        let (mut first_stream, _) = a_listener.accept().await.unwrap();
        let _hello =
            read_message::<_, wire::ClientFrame>(&mut first_stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
        write_message(
            &mut first_stream,
            &wire::ServerFrame {
                body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                    supports_outbox_relay: true,
                    accepted: true,
                    error: None,
                    capabilities: Vec::new(),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let _dropped_req =
            read_message::<_, wire::ClientFrame>(&mut first_stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
        drop(first_stream);

        // Primary recovers immediately and serves the retried request on reconnect.
        let (mut second_stream, _) = a_listener.accept().await.unwrap();
        let _hello2 =
            read_message::<_, wire::ClientFrame>(&mut second_stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
        write_message(
            &mut second_stream,
            &wire::ServerFrame {
                body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                    supports_outbox_relay: true,
                    accepted: true,
                    error: None,
                    capabilities: Vec::new(),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let frame =
            read_message::<_, wire::ClientFrame>(&mut second_stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
        let Some(wire::client_frame::Body::Request(request)) = frame.body else {
            panic!("expected request on recovered primary");
        };
        write_message(
            &mut second_stream,
            &wire::ServerFrame {
                body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                    rpc_id: request.rpc_id,
                    error: None,
                    body: Some(wire::response_envelope::Body::LoadSnapshot(
                        wire::LoadSnapshotResponse { snapshot: None },
                    )),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
    });

    // Secondary accepts TCP and never replies to ClientHello (hung handshake).
    let b_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b_endpoint = b_listener.local_addr().unwrap().to_string();
    let b_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = b_listener.accept().await {
            held.push(stream);
        }
    });

    let observer = Arc::new(CandidateObserver::default());
    let mut config = candidate_config(vec![a_endpoint, b_endpoint], observer.clone());
    config.connect_timeout = Duration::from_secs(5);
    config.request_timeout = Duration::from_millis(600);
    let client = DbProxyClient::connect(config).await.unwrap();

    let result = timeout(
        Duration::from_secs(2),
        client.load(&RecordKey::new("test", "two-candidate-recover").unwrap()),
    )
    .await
    .expect("two-candidate failover past hung B must recover on A within budget");
    assert!(result.unwrap().is_none());

    let attempts = observer.0.lock().unwrap().clone();
    assert_eq!(attempts[0], (0, ClientConnectionOutcome::Connected));
    assert_eq!(attempts[1], (1, ClientConnectionOutcome::Timeout));
    assert_eq!(attempts[2], (0, ClientConnectionOutcome::Connected));
    a_task.abort();
    b_task.abort();
}

#[tokio::test]
async fn post_handshake_pre_execution_rejection_on_fallback_preserves_unknown_write_outcome() {
    #[derive(Clone, Copy, Debug)]
    enum FallbackFault {
        Remote(wire::ErrorCode),
        MismatchedResponseBody,
        MalformedSaveBody,
        MalformedEmptyFrame,
    }

    for fault in [
        FallbackFault::Remote(wire::ErrorCode::Unauthorized),
        FallbackFault::Remote(wire::ErrorCode::ProtocolMismatch),
        FallbackFault::Remote(wire::ErrorCode::InvalidRequest),
        FallbackFault::MismatchedResponseBody,
        FallbackFault::MalformedSaveBody,
        FallbackFault::MalformedEmptyFrame,
    ] {
        let a_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a_endpoint = a_listener.local_addr().unwrap().to_string();
        let a_task = tokio::spawn(async move {
            let (mut stream, _) = a_listener.accept().await.unwrap();
            let _hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            write_message(
                &mut stream,
                &wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                        protocol_version: PROTOCOL_VERSION,
                        protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                        supports_outbox_relay: true,
                        accepted: true,
                        error: None,
                        capabilities: Vec::new(),
                    })),
                },
                DEFAULT_MAX_FRAME_BYTES,
            )
            .await
            .unwrap();
            // Read SaveSnapshot request so budget.may_have_sent() is true, then drop TCP.
            let _req = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            drop(stream);
        });

        // Fallback B completes handshake OK, then rejects pre-execution or returns a malformed/mismatched response.
        let b_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b_endpoint = b_listener.local_addr().unwrap().to_string();
        let b_task = tokio::spawn(async move {
            let (mut stream, _) = b_listener.accept().await.unwrap();
            let _hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            write_message(
                &mut stream,
                &wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                        protocol_version: PROTOCOL_VERSION,
                        protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                        supports_outbox_relay: true,
                        accepted: true,
                        error: None,
                        capabilities: Vec::new(),
                    })),
                },
                DEFAULT_MAX_FRAME_BYTES,
            )
            .await
            .unwrap();
            let frame = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            let Some(wire::client_frame::Body::Request(request)) = frame.body else {
                panic!("expected replayed write request on fallback");
            };
            let reply = match fault {
                FallbackFault::Remote(rejection_code) => wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                        rpc_id: request.rpc_id,
                        error: Some(wire::RpcError {
                            code: rejection_code as i32,
                            message: "fallback pre-execution rejection".into(),
                            ..Default::default()
                        }),
                        body: None,
                    })),
                },
                FallbackFault::MismatchedResponseBody => wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                        rpc_id: request.rpc_id,
                        error: None,
                        body: Some(wire::response_envelope::Body::LoadSnapshot(
                            wire::LoadSnapshotResponse { snapshot: None },
                        )),
                    })),
                },
                FallbackFault::MalformedSaveBody => wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                        rpc_id: request.rpc_id,
                        error: None,
                        body: Some(wire::response_envelope::Body::SaveSnapshot(
                            wire::SaveSnapshotResponse {
                                disposition: wire::WriteDisposition::Unspecified as i32,
                                revision: 0,
                            },
                        )),
                    })),
                },
                FallbackFault::MalformedEmptyFrame => wire::ServerFrame { body: None },
            };
            write_message(&mut stream, &reply, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap();
        });

        let observer = Arc::new(CandidateObserver::default());
        let client =
            DbProxyClient::connect(candidate_config(vec![a_endpoint, b_endpoint], observer))
                .await
                .unwrap();

        let write = SnapshotWrite {
            request_id: format!("fallback-reject-{fault:?}"),
            record: RecordKey::new("test", "fallback-reject").unwrap(),
            schema: "test.snapshot".to_string(),
            schema_version: 1,
            payload: b"hello".to_vec(),
            expected_revision: Some(Revision::ZERO),
            updated_at_unix_ms: 1,
        };
        let error = client.save(write).await.unwrap_err();
        assert!(
            matches!(error, ClientError::ConnectionClosed),
            "post-handshake {fault:?} on fallback must not mask unknown write outcome on primary: {error:?}"
        );
        a_task.abort();
        b_task.abort();
    }
}

#[tokio::test]
async fn unsent_first_attempt_preserves_explicit_fallback_rejection() {
    #[derive(Clone, Copy, Debug)]
    enum FallbackRejection {
        Remote(wire::ErrorCode),
        MismatchedBody,
    }

    for rejection in [
        FallbackRejection::Remote(wire::ErrorCode::InvalidRequest),
        FallbackRejection::Remote(wire::ErrorCode::Unauthorized),
        FallbackRejection::Remote(wire::ErrorCode::ProtocolMismatch),
        FallbackRejection::MismatchedBody,
    ] {
        let a = CandidateServer::new(CandidateBehavior::Healthy).await;
        let b_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b_endpoint = b_listener.local_addr().unwrap().to_string();
        let b_task = tokio::spawn(async move {
            let (mut stream, _) = b_listener.accept().await.unwrap();
            let _hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            write_message(
                &mut stream,
                &wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                        protocol_version: PROTOCOL_VERSION,
                        protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                        supports_outbox_relay: true,
                        accepted: true,
                        error: None,
                        capabilities: Vec::new(),
                    })),
                },
                DEFAULT_MAX_FRAME_BYTES,
            )
            .await
            .unwrap();
            let frame = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            let Some(wire::client_frame::Body::Request(request)) = frame.body else {
                panic!("expected request on fallback");
            };
            let reply = match rejection {
                FallbackRejection::Remote(code) => wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                        rpc_id: request.rpc_id,
                        error: Some(wire::RpcError {
                            code: code as i32,
                            message: "explicit fallback rejection".into(),
                            ..Default::default()
                        }),
                        body: None,
                    })),
                },
                FallbackRejection::MismatchedBody => wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                        rpc_id: request.rpc_id,
                        error: None,
                        body: Some(wire::response_envelope::Body::LoadSnapshot(
                            wire::LoadSnapshotResponse { snapshot: None },
                        )),
                    })),
                },
            };
            write_message(&mut stream, &reply, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap();
        });

        let observer = Arc::new(CandidateObserver::default());
        let client = DbProxyClient::connect(candidate_config(
            vec![a.endpoint.clone(), b_endpoint],
            observer,
        ))
        .await
        .unwrap();
        // Close primary before the request begins so the first attempt never sends any bytes
        // (`first_may_have_sent == false`) and fails with `ConnectionUnusable`.
        client.current().shared.mark_unusable();

        let write = SnapshotWrite {
            request_id: format!("unsent-fallback-{rejection:?}"),
            record: RecordKey::new("test", "unsent-fallback").unwrap(),
            schema: "test.snapshot".to_string(),
            schema_version: 1,
            payload: b"hello".to_vec(),
            expected_revision: Some(Revision::ZERO),
            updated_at_unix_ms: 1,
        };
        let error = client.save(write).await.unwrap_err();
        match rejection {
            FallbackRejection::Remote(expected_code) => assert!(
                matches!(
                    error,
                    ClientError::Remote(RemoteError { code, .. }) if code == expected_code
                ),
                "when first attempt never sent bytes, fallback {expected_code:?} must not be masked by first connection error: {error:?}"
            ),
            FallbackRejection::MismatchedBody => assert!(
                matches!(error, ClientError::UnexpectedResponse(_)),
                "when first attempt never sent bytes, fallback UnexpectedResponse must not be masked: {error:?}"
            ),
        }
        b_task.abort();
    }
}

#[tokio::test]
async fn sent_read_only_request_preserves_explicit_fallback_rejection() {
    #[derive(Clone, Copy, Debug)]
    enum FallbackRejection {
        Remote(wire::ErrorCode),
        MismatchedBody,
    }

    for rejection in [
        FallbackRejection::Remote(wire::ErrorCode::InvalidRequest),
        FallbackRejection::Remote(wire::ErrorCode::Unauthorized),
        FallbackRejection::Remote(wire::ErrorCode::ProtocolMismatch),
        FallbackRejection::MismatchedBody,
    ] {
        let a_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a_endpoint = a_listener.local_addr().unwrap().to_string();
        let a_task = tokio::spawn(async move {
            let (mut stream, _) = a_listener.accept().await.unwrap();
            let _hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            write_message(
                &mut stream,
                &wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                        protocol_version: PROTOCOL_VERSION,
                        protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                        supports_outbox_relay: true,
                        accepted: true,
                        error: None,
                        capabilities: Vec::new(),
                    })),
                },
                DEFAULT_MAX_FRAME_BYTES,
            )
            .await
            .unwrap();
            // Receive the read-only LoadSnapshot frame (`first_may_have_sent == true`) then drop TCP.
            let _req = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            drop(stream);
        });

        let b_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b_endpoint = b_listener.local_addr().unwrap().to_string();
        let b_task = tokio::spawn(async move {
            let (mut stream, _) = b_listener.accept().await.unwrap();
            let _hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            write_message(
                &mut stream,
                &wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                        protocol_version: PROTOCOL_VERSION,
                        protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                        supports_outbox_relay: true,
                        accepted: true,
                        error: None,
                        capabilities: Vec::new(),
                    })),
                },
                DEFAULT_MAX_FRAME_BYTES,
            )
            .await
            .unwrap();
            let frame = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            let Some(wire::client_frame::Body::Request(request)) = frame.body else {
                panic!("expected LoadSnapshot request on fallback");
            };
            let reply = match rejection {
                FallbackRejection::Remote(code) => wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                        rpc_id: request.rpc_id,
                        error: Some(wire::RpcError {
                            code: code as i32,
                            message: "explicit read rejection on fallback".into(),
                            ..Default::default()
                        }),
                        body: None,
                    })),
                },
                FallbackRejection::MismatchedBody => wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                        rpc_id: request.rpc_id,
                        error: None,
                        body: Some(wire::response_envelope::Body::SaveSnapshot(
                            wire::SaveSnapshotResponse {
                                disposition: wire::WriteDisposition::Applied as i32,
                                revision: 1,
                            },
                        )),
                    })),
                },
            };
            write_message(&mut stream, &reply, DEFAULT_MAX_FRAME_BYTES)
                .await
                .unwrap();
        });

        let observer = Arc::new(CandidateObserver::default());
        let client =
            DbProxyClient::connect(candidate_config(vec![a_endpoint, b_endpoint], observer))
                .await
                .unwrap();

        let error = client
            .load(&RecordKey::new("test", "read-fallback").unwrap())
            .await
            .unwrap_err();
        match rejection {
            FallbackRejection::Remote(expected_code) => assert!(
                matches!(
                    error,
                    ClientError::Remote(RemoteError { code, .. }) if code == expected_code
                ),
                "read-only request after primary drop must surface fallback {expected_code:?}, not primary ConnectionClosed: {error:?}"
            ),
            FallbackRejection::MismatchedBody => assert!(
                matches!(error, ClientError::UnexpectedResponse(_)),
                "read-only request after primary drop must surface fallback UnexpectedResponse: {error:?}"
            ),
        }
        a_task.abort();
        b_task.abort();
    }
}

#[test]
fn is_mutating_request_classifies_all_14_rpc_variants() {
    let record = wire::RecordKey {
        namespace: "ns".to_string(),
        key: "k".to_string(),
    };
    let write = wire::SaveSnapshotRequest {
        request_id: "r".to_string(),
        record: Some(record.clone()),
        schema: "s".to_string(),
        schema_version: 1,
        payload: Vec::new(),
        expected_revision: None,
        updated_at_unix_ms: 1,
        lease_fences: Vec::new(),
    };
    let read_bodies = [
        wire::request_envelope::Body::LoadSnapshot(wire::LoadSnapshotRequest {
            record: Some(record.clone()),
            allow_stale: false,
            min_revision: None,
        }),
        wire::request_envelope::Body::LoadMultiSnapshot(wire::LoadMultiSnapshotRequest {
            records: vec![record.clone()],
            allow_stale: false,
            min_revisions: Vec::new(),
        }),
        wire::request_envelope::Body::LoadTransaction(wire::LoadTransactionRequest {
            operation_id: "op".to_string(),
            record: Some(record.clone()),
        }),
        wire::request_envelope::Body::LoadMultiTransaction(wire::LoadMultiTransactionRequest {
            operation_id: "op".to_string(),
            records: vec![record.clone()],
        }),
        wire::request_envelope::Body::LoadTrade(wire::LoadTradeRequest {
            trade_id: "t".to_string(),
        }),
        wire::request_envelope::Body::LoadTradeTransaction(wire::LoadTradeTransactionRequest {
            operation_id: "op".to_string(),
            trade_id: "t".to_string(),
        }),
        wire::request_envelope::Body::GetLease(wire::GetLeaseRequest {
            resource_type: "map_instance".to_string(),
            resource_id: "r".to_string(),
        }),
    ];
    for body in &read_bodies {
        assert!(!is_mutating_request(body), "expected read-only: {body:?}");
    }
    let write_bodies = [
        wire::request_envelope::Body::SaveSnapshot(write.clone()),
        wire::request_envelope::Body::SaveMultiSnapshot(wire::SaveMultiSnapshotRequest {
            writes: vec![write.clone()],
            lease_fences: Vec::new(),
        }),
        wire::request_envelope::Body::EnqueueSnapshot(wire::EnqueueSnapshotRequest {
            write: Some(write.clone()),
        }),
        wire::request_envelope::Body::EnqueueMultiSnapshot(wire::EnqueueMultiSnapshotRequest {
            writes: vec![write],
        }),
        wire::request_envelope::Body::ApplyTransaction(wire::ApplyTransactionRequest {
            operation_id: "op".to_string(),
            record: Some(record.clone()),
            schema: "s".to_string(),
            schema_version: 1,
            expected_revision: 0,
            payload: Vec::new(),
            result: Vec::new(),
            updated_at_unix_ms: 1,
            lease_fences: Vec::new(),
        }),
        wire::request_envelope::Body::ApplyMultiTransaction(wire::ApplyMultiTransactionRequest {
            operation_id: "op".to_string(),
            writes: Vec::new(),
            result: Vec::new(),
            lease_fences: Vec::new(),
        }),
        wire::request_envelope::Body::ApplyTradeTransaction(wire::ApplyTradeTransactionRequest {
            operation_id: "op".to_string(),
            transition: None,
            writes: Vec::new(),
            ledger_postings: Vec::new(),
            outbox_events: Vec::new(),
            result: Vec::new(),
        }),
        wire::request_envelope::Body::CommitRecords(wire::CommitRecordsRequest {
            operation_id: "op".to_string(),
            writes: Vec::new(),
            result: Vec::new(),
            appends: Vec::new(),
            outbox_events: Vec::new(),
            lease_fences: Vec::new(),
        }),
        wire::request_envelope::Body::AcquireLease(wire::AcquireLeaseRequest {
            resource_type: "map_instance".to_string(),
            resource_id: "r".to_string(),
            owner_instance: "owner".to_string(),
            ttl_ms: 1000,
            pending_ttl_ms: 500,
            request_id: "req".to_string(),
        }),
        wire::request_envelope::Body::ActivateLease(wire::ActivateLeaseRequest {
            resource_type: "map_instance".to_string(),
            resource_id: "r".to_string(),
            authority_era: 1,
            epoch: 1,
            owner_instance: "owner".to_string(),
            request_id: "req".to_string(),
        }),
        wire::request_envelope::Body::RenewLease(wire::RenewLeaseRequest {
            resource_type: "map_instance".to_string(),
            resource_id: "r".to_string(),
            authority_era: 1,
            epoch: 1,
            owner_instance: "owner".to_string(),
            ttl_ms: 1000,
            request_id: "req".to_string(),
        }),
        wire::request_envelope::Body::ReleaseLease(wire::ReleaseLeaseRequest {
            resource_type: "map_instance".to_string(),
            resource_id: "r".to_string(),
            authority_era: 1,
            epoch: 1,
            owner_instance: "owner".to_string(),
            request_id: "req".to_string(),
        }),
        wire::request_envelope::Body::RotateLeaseAuthorityEra(
            wire::RotateLeaseAuthorityEraRequest {
                reason: "restore".to_string(),
            },
        ),
    ];
    for body in &write_bodies {
        assert!(is_mutating_request(body), "expected mutating: {body:?}");
    }
}

#[tokio::test]
async fn client_rejects_mismatched_or_wrong_type_responses_across_all_rpc_methods() {
    use std::collections::VecDeque;
    use tiangz_dbproxy_core::{
        CommitEffects, MultiRecordTransactionalWrite, TradeState, TradeTransaction,
        TradeTransition, TransactionalRecordWrite, TransactionalWrite,
    };

    let scripted: Arc<std::sync::Mutex<VecDeque<Option<wire::response_envelope::Body>>>> =
        Arc::new(std::sync::Mutex::new(VecDeque::new()));
    let scripted_srv = Arc::clone(&scripted);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _hello = read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        write_message(
            &mut stream,
            &wire::ServerFrame {
                body: Some(wire::server_frame::Body::Hello(wire::ServerHello {
                    protocol_version: PROTOCOL_VERSION,
                    protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                    supports_outbox_relay: true,
                    accepted: true,
                    error: None,
                    capabilities: Vec::new(),
                })),
            },
            DEFAULT_MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        while let Ok(Some(frame)) =
            read_message::<_, wire::ClientFrame>(&mut stream, DEFAULT_MAX_FRAME_BYTES).await
        {
            let Some(wire::client_frame::Body::Request(req)) = frame.body else {
                panic!("expected request");
            };
            let body = scripted_srv.lock().unwrap().pop_front().flatten();
            write_message(
                &mut stream,
                &wire::ServerFrame {
                    body: Some(wire::server_frame::Body::Response(wire::ResponseEnvelope {
                        rpc_id: req.rpc_id,
                        error: None,
                        body,
                    })),
                },
                DEFAULT_MAX_FRAME_BYTES,
            )
            .await
            .unwrap();
        }
    });

    let observer = Arc::new(CandidateObserver::default());
    let client = DbProxyClient::connect(candidate_config(vec![endpoint], observer))
        .await
        .unwrap();

    let rec_a = RecordKey::new("ns", "a").unwrap();
    let rec_b = RecordKey::new("ns", "b").unwrap();
    let wrong_rec = RecordKey::new("ns", "wrong").unwrap();
    let wire_a = wire::RecordKey::from(&rec_a);
    let wire_wrong = wire::RecordKey::from(&wrong_rec);
    let wrong_body = || {
        Some(wire::response_envelope::Body::EnqueueSnapshot(
            wire::EnqueueSnapshotResponse { accepted: true },
        ))
    };
    let make_write = |rec: &RecordKey, expected_revision: Option<Revision>| SnapshotWrite {
        request_id: format!("req-{}", rec.key),
        record: rec.clone(),
        schema: "s".to_string(),
        schema_version: 1,
        payload: vec![1],
        expected_revision,
        updated_at_unix_ms: 1,
    };

    // load: wrong type
    scripted.lock().unwrap().push_back(wrong_body());
    assert!(matches!(
        client.load(&rec_a).await,
        Err(ClientError::UnexpectedResponse(_))
    ));

    // load_multi: wrong type, wrong count, mismatched record
    scripted.lock().unwrap().extend([
        wrong_body(),
        Some(wire::response_envelope::Body::LoadMultiSnapshot(
            wire::LoadMultiSnapshotResponse { entries: vec![] },
        )),
        Some(wire::response_envelope::Body::LoadMultiSnapshot(
            wire::LoadMultiSnapshotResponse {
                entries: vec![wire::LoadMultiSnapshotEntry {
                    snapshot: Some(wire::SnapshotEnvelope {
                        record: Some(wire_wrong.clone()),
                        schema: "s".into(),
                        schema_version: 1,
                        revision: 1,
                        payload: vec![],
                        updated_at_unix_ms: 1,
                    }),
                }],
            },
        )),
    ]);
    for _ in 0..3 {
        assert!(matches!(
            client.load_multi(std::slice::from_ref(&rec_a)).await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }

    // save: wrong type, invalid disposition, zero revision, expected_revision mismatch
    scripted.lock().unwrap().extend([
        Some(wire::response_envelope::Body::LoadSnapshot(
            wire::LoadSnapshotResponse { snapshot: None },
        )),
        Some(wire::response_envelope::Body::SaveSnapshot(
            wire::SaveSnapshotResponse {
                disposition: wire::WriteDisposition::Unspecified as i32,
                revision: 1,
            },
        )),
        Some(wire::response_envelope::Body::SaveSnapshot(
            wire::SaveSnapshotResponse {
                disposition: wire::WriteDisposition::Applied as i32,
                revision: 0,
            },
        )),
        Some(wire::response_envelope::Body::SaveSnapshot(
            wire::SaveSnapshotResponse {
                disposition: wire::WriteDisposition::Applied as i32,
                revision: 2,
            },
        )),
    ]);
    for _ in 0..4 {
        assert!(matches!(
            client.save(make_write(&rec_a, Some(Revision::ZERO))).await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }

    // save_multi: wrong type, wrong count, invalid entry shape (both None)
    scripted.lock().unwrap().extend([
        wrong_body(),
        Some(wire::response_envelope::Body::SaveMultiSnapshot(
            wire::SaveMultiSnapshotResponse { entries: vec![] },
        )),
        Some(wire::response_envelope::Body::SaveMultiSnapshot(
            wire::SaveMultiSnapshotResponse {
                entries: vec![wire::SaveMultiSnapshotEntry {
                    result: None,
                    error: None,
                }],
            },
        )),
    ]);
    for _ in 0..3 {
        assert!(matches!(
            client
                .save_multi(std::slice::from_ref(&make_write(
                    &rec_a,
                    Some(Revision::ZERO)
                )))
                .await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }

    // enqueue_snapshot: wrong type, accepted=false; enqueue_multi_snapshot: wrong type, wrong count, invalid shape
    scripted.lock().unwrap().extend([
        Some(wire::response_envelope::Body::LoadSnapshot(
            wire::LoadSnapshotResponse { snapshot: None },
        )),
        Some(wire::response_envelope::Body::EnqueueSnapshot(
            wire::EnqueueSnapshotResponse { accepted: false },
        )),
        Some(wire::response_envelope::Body::LoadSnapshot(
            wire::LoadSnapshotResponse { snapshot: None },
        )),
        Some(wire::response_envelope::Body::EnqueueMultiSnapshot(
            wire::EnqueueMultiSnapshotResponse { entries: vec![] },
        )),
        Some(wire::response_envelope::Body::EnqueueMultiSnapshot(
            wire::EnqueueMultiSnapshotResponse {
                entries: vec![wire::EnqueueMultiSnapshotEntry {
                    accepted: false,
                    error: None,
                }],
            },
        )),
    ]);
    for _ in 0..2 {
        assert!(matches!(
            client.enqueue_snapshot(make_write(&rec_a, None)).await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }
    for _ in 0..3 {
        assert!(matches!(
            client
                .enqueue_multi_snapshot(std::slice::from_ref(&make_write(&rec_a, None)))
                .await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }

    // apply_transaction: wrong type, mismatched new_revision, invalid disposition
    scripted.lock().unwrap().extend([
        wrong_body(),
        Some(wire::response_envelope::Body::ApplyTransaction(
            wire::ApplyTransactionResponse {
                disposition: wire::WriteDisposition::Applied as i32,
                new_revision: 9,
                result: vec![],
            },
        )),
        Some(wire::response_envelope::Body::ApplyTransaction(
            wire::ApplyTransactionResponse {
                disposition: wire::WriteDisposition::Unspecified as i32,
                new_revision: 1,
                result: vec![],
            },
        )),
    ]);
    for _ in 0..3 {
        let tx = TransactionalWrite {
            operation_id: "tx-op".to_string(),
            record: rec_a.clone(),
            schema: "s".to_string(),
            schema_version: 1,
            expected_revision: Revision::ZERO,
            payload: vec![1],
            result: vec![],
            updated_at_unix_ms: 1,
        };
        assert!(matches!(
            client.apply_transaction(tx).await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }

    // load_transaction: wrong type, missing record, identity mismatch (operation_id / new_revision=0)
    scripted.lock().unwrap().extend([
        wrong_body(),
        Some(wire::response_envelope::Body::LoadTransaction(
            wire::LoadTransactionResponse {
                receipt: Some(wire::TransactionReceipt {
                    operation_id: "tx-op".into(),
                    record: None,
                    new_revision: 1,
                    result: vec![],
                }),
            },
        )),
        Some(wire::response_envelope::Body::LoadTransaction(
            wire::LoadTransactionResponse {
                receipt: Some(wire::TransactionReceipt {
                    operation_id: "wrong-op".into(),
                    record: Some(wire_a.clone()),
                    new_revision: 1,
                    result: vec![],
                }),
            },
        )),
        Some(wire::response_envelope::Body::LoadTransaction(
            wire::LoadTransactionResponse {
                receipt: Some(wire::TransactionReceipt {
                    operation_id: "tx-op".into(),
                    record: Some(wire_a.clone()),
                    new_revision: 0,
                    result: vec![],
                }),
            },
        )),
    ]);
    for _ in 0..4 {
        assert!(matches!(
            client.load_transaction("tx-op", &rec_a).await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }

    // apply_multi_transaction & commit_records: wrong type, missing record, mismatched record set, invalid disposition
    let multi_req = || MultiRecordTransactionalWrite {
        operation_id: "multi-op".to_string(),
        writes: vec![TransactionalRecordWrite {
            record: rec_a.clone(),
            schema: "s".to_string(),
            schema_version: 1,
            expected_revision: Revision::ZERO,
            payload: vec![1],
            updated_at_unix_ms: 1,
        }],
        result: vec![],
    };
    scripted.lock().unwrap().extend([
        wrong_body(),
        Some(wire::response_envelope::Body::ApplyMultiTransaction(
            wire::ApplyMultiTransactionResponse {
                disposition: wire::WriteDisposition::Applied as i32,
                records: vec![wire::MultiTransactionRecordReceipt {
                    record: None,
                    new_revision: 1,
                }],
                result: vec![],
            },
        )),
        Some(wire::response_envelope::Body::ApplyMultiTransaction(
            wire::ApplyMultiTransactionResponse {
                disposition: wire::WriteDisposition::Applied as i32,
                records: vec![wire::MultiTransactionRecordReceipt {
                    record: Some(wire_wrong.clone()),
                    new_revision: 1,
                }],
                result: vec![],
            },
        )),
        Some(wire::response_envelope::Body::ApplyMultiTransaction(
            wire::ApplyMultiTransactionResponse {
                disposition: wire::WriteDisposition::Unspecified as i32,
                records: vec![wire::MultiTransactionRecordReceipt {
                    record: Some(wire_a.clone()),
                    new_revision: 1,
                }],
                result: vec![],
            },
        )),
        wrong_body(),
        Some(wire::response_envelope::Body::CommitRecords(
            wire::ApplyMultiTransactionResponse {
                disposition: 999,
                records: vec![wire::MultiTransactionRecordReceipt {
                    record: Some(wire_a.clone()),
                    new_revision: 1,
                }],
                result: vec![],
            },
        )),
    ]);
    for _ in 0..4 {
        assert!(matches!(
            client.apply_multi_transaction(multi_req()).await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }
    for _ in 0..2 {
        assert!(matches!(
            client
                .commit_records(multi_req(), CommitEffects::default())
                .await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }

    // load_multi_transaction: wrong type, mismatched op_id, missing record, mismatched record set / new_revision=0
    scripted.lock().unwrap().extend([
        wrong_body(),
        Some(wire::response_envelope::Body::LoadMultiTransaction(
            wire::LoadMultiTransactionResponse {
                receipt: Some(wire::MultiTransactionReceipt {
                    operation_id: "other-op".into(),
                    records: vec![wire::MultiTransactionRecordReceipt {
                        record: Some(wire_a.clone()),
                        new_revision: 1,
                    }],
                    result: vec![],
                }),
            },
        )),
        Some(wire::response_envelope::Body::LoadMultiTransaction(
            wire::LoadMultiTransactionResponse {
                receipt: Some(wire::MultiTransactionReceipt {
                    operation_id: "multi-op".into(),
                    records: vec![wire::MultiTransactionRecordReceipt {
                        record: None,
                        new_revision: 1,
                    }],
                    result: vec![],
                }),
            },
        )),
        Some(wire::response_envelope::Body::LoadMultiTransaction(
            wire::LoadMultiTransactionResponse {
                receipt: Some(wire::MultiTransactionReceipt {
                    operation_id: "multi-op".into(),
                    records: vec![wire::MultiTransactionRecordReceipt {
                        record: Some(wire_a.clone()),
                        new_revision: 0,
                    }],
                    result: vec![],
                }),
            },
        )),
    ]);
    for _ in 0..4 {
        assert!(matches!(
            client
                .load_multi_transaction("multi-op", std::slice::from_ref(&rec_a))
                .await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }

    // load_trade & apply_trade_transaction & load_trade_transaction
    let trade_tx = || TradeTransaction {
        operation_id: "trade-op".to_string(),
        transition: TradeTransition {
            trade_id: "trade-1".to_string(),
            expected_version: Revision::ZERO,
            expected_state: None,
            next_state: TradeState::Escrowed,
            payload: Vec::new(),
            updated_at_unix_ms: 1,
        },
        writes: vec![TransactionalRecordWrite {
            record: rec_b.clone(),
            schema: "s".to_string(),
            schema_version: 1,
            expected_revision: Revision::ZERO,
            payload: Vec::new(),
            updated_at_unix_ms: 1,
        }],
        ledger_postings: Vec::new(),
        outbox_events: Vec::new(),
        result: Vec::new(),
    };
    scripted.lock().unwrap().extend([
        wrong_body(),
        Some(wire::response_envelope::Body::LoadTrade(
            wire::LoadTradeResponse {
                trade: Some(wire::TradeEnvelope {
                    trade_id: "wrong-trade".into(),
                    version: 1,
                    state: wire::TradeState::Escrowed as i32,
                    payload: vec![],
                    updated_at_unix_ms: 1,
                }),
            },
        )),
        wrong_body(),
        Some(wire::response_envelope::Body::ApplyTradeTransaction(
            wire::ApplyTradeTransactionResponse {
                disposition: wire::WriteDisposition::Applied as i32,
                receipt: None,
            },
        )),
        Some(wire::response_envelope::Body::ApplyTradeTransaction(
            wire::ApplyTradeTransactionResponse {
                disposition: wire::WriteDisposition::Unspecified as i32,
                receipt: Some(wire::TradeReceipt {
                    operation_id: "trade-op".into(),
                    trade_id: "trade-1".into(),
                    new_trade_version: 1,
                    state: wire::TradeState::Escrowed as i32,
                    records: vec![wire::MultiTransactionRecordReceipt {
                        record: Some(wire::RecordKey::from(&rec_b)),
                        new_revision: 1,
                    }],
                    ledger_posting_ids: vec![],
                    outbox_event_ids: vec![],
                    result: vec![],
                }),
            },
        )),
        wrong_body(),
        Some(wire::response_envelope::Body::LoadTradeTransaction(
            wire::LoadTradeTransactionResponse {
                receipt: Some(wire::TradeReceipt {
                    operation_id: "wrong-op".into(),
                    trade_id: "trade-1".into(),
                    new_trade_version: 1,
                    state: wire::TradeState::Escrowed as i32,
                    records: vec![wire::MultiTransactionRecordReceipt {
                        record: Some(wire::RecordKey::from(&rec_b)),
                        new_revision: 1,
                    }],
                    ledger_posting_ids: vec![],
                    outbox_event_ids: vec![],
                    result: vec![],
                }),
            },
        )),
    ]);
    for _ in 0..2 {
        assert!(matches!(
            client.load_trade("trade-1").await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }
    for _ in 0..3 {
        assert!(matches!(
            client.apply_trade_transaction(trade_tx()).await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }
    for _ in 0..2 {
        assert!(matches!(
            client.load_trade_transaction("trade-op", "trade-1").await,
            Err(ClientError::UnexpectedResponse(_))
        ));
    }

    server.abort();
}
