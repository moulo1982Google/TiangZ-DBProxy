//! DBProxy 的异步 Rust 客户端。
//! Async Rust client for DBProxy.
//!
//! 一条连接可同时有多个请求在途（上限见 `ClientConfig::max_in_flight`），响应按 rpc_id 对应；
//! 服务端保证同一连接上涉及同一记录、操作或交易的请求按发送顺序执行。连接池按记录稳定路由，
//! 所以同一记录的请求始终走同一连接。不能在 TiangZ 业务线程中等待同步数据库调用。
//! One connection carries several in-flight requests (bounded by `ClientConfig::max_in_flight`) whose
//! responses are matched by rpc_id; the server runs requests of one connection that share a record,
//! operation or trade in send order. The pool routes each record to a stable connection. TiangZ business
//! threads must never perform blocking database I/O.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    hash::{Hash, Hasher},
    io,
    sync::{
        Arc, Mutex as StdMutex, PoisonError, RwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use thiserror::Error;
mod request_budget;
use request_budget::RequestBudget;
use tiangz_dbproxy_core::{
    AcquireLeaseRequest, ActivateLeaseRequest, AdvanceProducerWatermarkRequest,
    AsyncMultiRecordTransactionStore, AsyncSnapshotStore, AsyncTradeStore, AsyncTransactionalStore,
    GetLeaseOutcome, GetLeaseRequest, GetProducerStreamResultRequest, LEASE_FENCING_CAPABILITY,
    LeaseFenceToken, LeaseMutationOutcome, MultiRecordTransactionReceipt,
    MultiRecordTransactionalWrite, MultiRecordTransactionalWriteOutcome, OpenProducerStreamRequest,
    PRODUCER_WATERMARK_CAPABILITY, ProducerEpochSealOutcome, ProducerMultiTransactionOutcome,
    ProducerMultiTransactionalWrite, ProducerStreamResultRecord, ProducerStreamState,
    ProducerWatermarkAdvanceOutcome, RecordKey, ReleaseLeaseRequest, RenewLeaseRequest, Revision,
    RotateLeaseAuthorityEraOutcome, RotateLeaseAuthorityEraRequest, RotateProducerStreamEraOutcome,
    RotateProducerStreamEraRequest, SealProducerEpochRequest, SkipProducerSeqOutcome,
    SkipProducerStreamSeqRequest, SnapshotEnvelope, SnapshotWrite, SnapshotWriteOutcome,
    TradeEnvelope, TradeReceipt, TradeTransaction, TradeTransactionOutcome, TransactionReceipt,
    TransactionRecordReceipt, TransactionalWrite, TransactionalWriteOutcome,
    normalize_lease_fences,
};
use tiangz_dbproxy_protocol::{
    DEFAULT_MAX_FRAME_BYTES, MAX_AUTH_TOKEN_BYTES, MAX_BATCH_LOAD_RECORDS,
    MAX_BATCH_SNAPSHOT_WRITES, MAX_CLIENT_NAME_BYTES, MAX_TRANSACTION_RECORDS,
    PROTOCOL_FINGERPRINT, PROTOCOL_VERSION, ProtocolError, encoded_frame_len, read_message,
    to_wire_lease_fences, wire, write_message,
};
#[cfg(test)]
use tokio::time::timeout;
use tokio::{
    io::AsyncWrite,
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{Mutex, MutexGuard, Semaphore, oneshot},
    task::JoinHandle,
};

/// 每条连接默认同时在途的请求数，与服务端默认值一致。
/// Default in-flight requests per connection, matching the server default.
pub const DEFAULT_MAX_IN_FLIGHT: usize = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClientConnectionOutcome {
    Connected,
    Timeout,
    Unavailable,
    Rejected,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClientRequestOutcome {
    Success,
    Timeout,
    Unavailable,
    RemoteError,
    ProtocolError,
}

/// 单次已结束请求的互斥锁等待与持锁处理时间；不包含重连或外层重试。
/// Timing for one completed attempt, excluding reconnects and outer retries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClientRequestTiming {
    pub queue_wait: Duration,
    /// 包含客户端编解码、网络及服务端处理，不是数据库执行时间；失效连接可能未发送。
    /// Includes codec, network and server work, not SQL alone; an unusable connection may not send.
    pub exchange: Duration,
}

impl ClientRequestTiming {
    pub fn total(self) -> Duration {
        self.queue_wait.saturating_add(self.exchange)
    }
}

/// 可选的低开销客户端观测器。实现只能记录有界指标，不得把RecordKey或幂等ID作为标签。
/// Optional low-overhead client observer. Implementations must not label metrics with RecordKey or idempotency IDs.
pub trait ClientObserver: Send + Sync + 'static {
    fn connection_attempt(
        &self,
        endpoint_index: usize,
        elapsed: Duration,
        outcome: ClientConnectionOutcome,
    );

    fn endpoint_failover(&self, from_endpoint_index: usize, to_endpoint_index: usize);

    fn request_attempt(
        &self,
        endpoint_index: usize,
        operation: &'static str,
        elapsed: Duration,
        outcome: ClientRequestOutcome,
    );

    /// 分阶段回调默认转发旧回调一次，已有观察者无需修改；回调不得阻塞。
    /// Defaults to exactly one legacy callback for compatibility; observers must not block.
    fn request_attempt_timed(
        &self,
        endpoint_index: usize,
        operation: &'static str,
        timing: ClientRequestTiming,
        outcome: ClientRequestOutcome,
    ) {
        self.request_attempt(endpoint_index, operation, timing.total(), outcome);
    }
}

/// 客户端连接参数；令牌只用于内部服务认证，不能写入日志或提交到生产配置。
/// Client connection settings; the internal token must not be logged or committed as production data.
#[derive(Clone)]
pub struct ClientConfig {
    pub endpoint: String,
    pub failover_endpoints: Arc<[String]>,
    pub auth_token: String,
    pub client_name: String,
    pub max_frame_bytes: usize,
    pub connect_timeout: Duration,
    /// 从 API 开始执行起的逻辑请求总预算，包含排队、重连和自动重试。
    /// Total logical request budget from API execution, including queues, reconnects and automatic retries.
    pub request_timeout: Duration,
    /// 每条连接同时在途的请求上限；超出时在客户端排队。
    /// In-flight requests per connection; excess requests queue in the client.
    pub max_in_flight: usize,
    /// 客户端要求服务端在握手阶段必须具备的可选能力列表（如 `producer_watermark_v1`）。
    /// Optional server capabilities required at handshake (for example `producer_watermark_v1`).
    pub required_capabilities: Vec<String>,
    pub observer: Option<Arc<dyn ClientObserver>>,
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClientConfig")
            .field("endpoint", &self.endpoint)
            .field("failover_endpoints", &self.failover_endpoints)
            .field("auth_token", &"[REDACTED]")
            .field("client_name", &self.client_name)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("max_in_flight", &self.max_in_flight)
            .field("required_capabilities", &self.required_capabilities)
            .field("observer", &self.observer.as_ref().map(|_| "configured"))
            .finish()
    }
}

impl ClientConfig {
    pub fn new(
        endpoint: impl Into<String>,
        auth_token: impl Into<String>,
        client_name: impl Into<String>,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            failover_endpoints: Arc::from([]),
            auth_token: auth_token.into(),
            client_name: client_name.into(),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(5),
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            required_capabilities: Vec::new(),
            observer: None,
        }
    }

    /// 声明握手必须具备的可选服务端能力（如 `PRODUCER_WATERMARK_CAPABILITY`）。
    /// Requires the given optional server capability during handshake.
    pub fn with_required_capability(mut self, capability: impl Into<String>) -> Self {
        let capability = capability.into();
        if !self.required_capabilities.iter().any(|c| c == &capability) {
            self.required_capabilities.push(capability);
        }
        self
    }

    /// 设置有序的故障切换地址；第一个地址仍然是首选 Endpoint。
    /// Set ordered failover endpoints; `endpoint` remains the preferred address.
    pub fn with_endpoints(mut self, endpoints: impl IntoIterator<Item = String>) -> Self {
        self.failover_endpoints = endpoints.into_iter().collect::<Vec<_>>().into();
        self
    }

    /// 安装运行时观测器；它不参与重试决策，也不能读取认证令牌。
    /// Install an observer that never participates in retry decisions or receives credentials.
    pub fn with_observer(mut self, observer: Arc<dyn ClientObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    fn endpoint_candidates(&self) -> Result<Vec<String>, ClientError> {
        let mut candidates = Vec::with_capacity(1 + self.failover_endpoints.len());
        for endpoint in
            std::iter::once(self.endpoint.clone()).chain(self.failover_endpoints.iter().cloned())
        {
            if endpoint.trim().is_empty() {
                return Err(ClientError::InvalidConfig("endpoint is empty"));
            }
            if !candidates.iter().any(|item| item == &endpoint) {
                candidates.push(endpoint);
            }
        }
        if candidates.is_empty() {
            return Err(ClientError::InvalidConfig("endpoint list is empty"));
        }
        Ok(candidates)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteError {
    pub code: wire::ErrorCode,
    pub message: String,
    pub actual_revision: Option<Revision>,
}

pub type BatchSnapshotWriteOutcome = Result<SnapshotWriteOutcome, RemoteError>;
pub type BatchSnapshotEnqueueOutcome = Result<(), RemoteError>;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("invalid client configuration: {0}")]
    InvalidConfig(&'static str),
    #[error("DBProxy connect timed out")]
    ConnectTimeout,
    #[error("DBProxy request timed out; its outcome is unknown")]
    RequestTimeout,
    #[error("DBProxy request timed out before sending; no request was submitted")]
    RequestNotSentTimeout,
    #[error("DBProxy connection can no longer be used")]
    ConnectionUnusable,
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    #[error("DBProxy closed the connection")]
    ConnectionClosed,
    #[error("unexpected DBProxy response: {0}")]
    UnexpectedResponse(&'static str),
    #[error("DBProxy rejected the request: {0:?}")]
    Remote(RemoteError),
}

enum ReconnectError {
    BudgetExhausted,
    Failed(ClientError),
}

type ResponseWaiter = oneshot::Sender<Result<wire::ResponseEnvelope, ClientError>>;

/// 读取端结束的原因；每个等待者各自得到一个对应的错误。
/// Why the read side ended; every waiter receives its own matching error.
#[derive(Clone, Debug)]
enum ConnectionFailure {
    Closed,
    Io(io::ErrorKind, String),
    Invalid,
    Unexpected(&'static str),
}

impl ConnectionFailure {
    fn from_protocol(error: &ProtocolError) -> Self {
        match error {
            ProtocolError::Io(error) => Self::Io(error.kind(), error.to_string()),
            _ => Self::Invalid,
        }
    }

    fn error(&self) -> ClientError {
        match self {
            Self::Closed => ClientError::ConnectionClosed,
            Self::Io(kind, message) => {
                ClientError::Protocol(ProtocolError::Io(io::Error::new(*kind, message.clone())))
            }
            Self::Invalid => ClientError::UnexpectedResponse("DBProxy sent an invalid frame"),
            Self::Unexpected(message) => ClientError::UnexpectedResponse(message),
        }
    }
}

#[derive(Default)]
struct PendingResponses {
    waiters: HashMap<u64, ResponseWaiter>,
    failure: Option<ConnectionFailure>,
}

/// 发送端与读取任务共享的连接状态。 / Connection state shared by senders and the reader task.
struct ConnectionShared {
    frames_received: AtomicU64,
    usable: AtomicBool,
    pending: StdMutex<PendingResponses>,
}

impl ConnectionShared {
    fn new() -> Self {
        Self {
            frames_received: AtomicU64::new(0),
            usable: AtomicBool::new(true),
            pending: StdMutex::new(PendingResponses::default()),
        }
    }

    fn pending(&self) -> std::sync::MutexGuard<'_, PendingResponses> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn usable(&self) -> bool {
        self.usable.load(Ordering::Acquire)
    }

    /// 不再分配新请求；已发出的请求仍可收到响应。 / Stop new requests; sent ones may still be answered.
    fn mark_unusable(&self) {
        self.usable.store(false, Ordering::Release);
    }

    fn register(
        &self,
        rpc_id: u64,
    ) -> Result<oneshot::Receiver<Result<wire::ResponseEnvelope, ClientError>>, ClientError> {
        let mut pending = self.pending();
        if let Some(failure) = &pending.failure {
            return Err(failure.error());
        }
        let (sender, receiver) = oneshot::channel();
        pending.waiters.insert(rpc_id, sender);
        Ok(receiver)
    }

    fn forget(&self, rpc_id: u64) {
        self.pending().waiters.remove(&rpc_id);
    }

    fn complete(&self, response: wire::ResponseEnvelope) {
        self.frames_received.fetch_add(1, Ordering::AcqRel);
        // 超时后才到的响应已无人等待，直接丢弃。 / Late responses after a timeout have no waiter.
        let waiter = self.pending().waiters.remove(&response.rpc_id);
        if let Some(waiter) = waiter {
            let _ = waiter.send(Ok(response));
        }
    }

    fn fail(&self, failure: ConnectionFailure) {
        self.mark_unusable();
        let waiters = {
            let mut pending = self.pending();
            pending.failure.get_or_insert(failure.clone());
            std::mem::take(&mut pending.waiters)
        };
        for waiter in waiters.into_values() {
            let _ = waiter.send(Err(failure.error()));
        }
    }
}

/// 一条已握手的物理连接。写入互斥，读取由独立任务按 rpc_id 分发。
/// One handshaken physical connection. Writes are exclusive; a reader task routes responses by rpc_id.
struct ClientConnection {
    endpoint_index: usize,
    writer: Mutex<Option<OwnedWriteHalf>>,
    shared: Arc<ConnectionShared>,
    next_rpc_id: AtomicU64,
    in_flight: Semaphore,
    max_frame_bytes: usize,
    server_capabilities: HashSet<String>,
    reader: JoinHandle<()>,
}

impl Drop for ClientConnection {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

/// 写入中途失败或被取消时，帧可能只写了一半：关闭写端，服务端据此结束连接。
/// A write that fails or is cancelled midway may leave half a frame: close the write side so the server ends
/// the connection.
struct WriteAttempt<'a, W> {
    writer: MutexGuard<'a, Option<W>>,
    shared: &'a ConnectionShared,
    finished: bool,
}

impl<W> Drop for WriteAttempt<'_, W> {
    fn drop(&mut self) {
        if !self.finished {
            self.shared.mark_unusable();
            self.writer.take();
        }
    }
}

/// 在同一预算内写完整帧；编码超限在动连接前直接拒绝，部分写失败或取消时释放写端。
/// Checks encoded frame length before touching the connection or marking `may_have_sent`; drops the write side after partial failure or cancellation.
async fn write_request<W: AsyncWrite + Unpin>(
    writer: MutexGuard<'_, Option<W>>,
    shared: &ConnectionShared,
    frame: &wire::ClientFrame,
    maximum: usize,
    budget: &mut RequestBudget,
) -> Result<(), ClientError> {
    budget.check()?;
    let frame_len = encoded_frame_len(frame);
    if !(1..=maximum).contains(&frame_len) {
        return Err(ProtocolError::InvalidFrameLength {
            length: frame_len,
            maximum,
        }
        .into());
    }
    let mut attempt = WriteAttempt {
        writer,
        shared,
        finished: false,
    };
    let Some(writer) = attempt.writer.as_mut() else {
        attempt.finished = true;
        return Err(ClientError::ConnectionUnusable);
    };
    budget.start_write();
    match tokio::time::timeout_at(budget.deadline, write_message(writer, frame, maximum)).await {
        Ok(Ok(())) => {
            attempt.finished = true;
            Ok(())
        }
        Ok(Err(error)) => Err(error.into()),
        Err(_) => Err(ClientError::RequestTimeout),
    }
}

/// 请求结束前被取消或超时时移除等待者，迟到的响应随即被丢弃。
/// Removes the waiter when the request is cancelled or times out, so a late response is discarded.
struct Registration<'a> {
    shared: &'a ConnectionShared,
    rpc_id: u64,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.shared.forget(self.rpc_id);
    }
}

impl ClientConnection {
    fn new(
        stream: TcpStream,
        endpoint_index: usize,
        config: &ClientConfig,
        server_capabilities: HashSet<String>,
    ) -> Self {
        let (reader, writer) = stream.into_split();
        let shared = Arc::new(ConnectionShared::new());
        let reader = tokio::spawn(read_responses(
            reader,
            Arc::clone(&shared),
            config.max_frame_bytes,
        ));
        Self {
            endpoint_index,
            writer: Mutex::new(Some(writer)),
            shared,
            next_rpc_id: AtomicU64::new(1),
            in_flight: Semaphore::new(config.max_in_flight),
            max_frame_bytes: config.max_frame_bytes,
            server_capabilities,
            reader,
        }
    }

    fn supports_capability(&self, capability: &str) -> bool {
        self.server_capabilities.contains(capability)
    }

    /// 发送一个请求并等待其响应；`queue_wait` 记录等待在途名额与写入权的时间。
    /// Send one request and await its response; `queue_wait` records the wait for a slot and the writer.
    async fn exchange(
        &self,
        body: wire::request_envelope::Body,
        started_at: Instant,
        queue_wait: &mut Duration,
        budget: &mut RequestBudget,
    ) -> Result<wire::ResponseEnvelope, ClientError> {
        budget.check()?;
        if !self.shared.usable() {
            return Err(ClientError::ConnectionUnusable);
        }
        let queued = tokio::time::timeout_at(budget.deadline, async {
            let slot = self
                .in_flight
                .acquire()
                .await
                .map_err(|_| ClientError::ConnectionUnusable)?;
            Ok::<_, ClientError>((slot, self.writer.lock().await))
        })
        .await;
        *queue_wait = started_at.elapsed();
        let (_slot, writer) = queued.map_err(|_| budget.timeout_error())??;
        budget.check()?;
        if !self.shared.usable() || writer.is_none() {
            return Err(ClientError::ConnectionUnusable);
        }
        let rpc_id = self.next_rpc_id.fetch_add(1, Ordering::Relaxed);
        let response = self.shared.register(rpc_id)?;
        let _registration = Registration {
            shared: &self.shared,
            rpc_id,
        };
        let frame = wire::ClientFrame {
            body: Some(wire::client_frame::Body::Request(wire::RequestEnvelope {
                rpc_id,
                body: Some(body),
            })),
        };
        let frames_before = self.shared.frames_received.load(Ordering::Acquire);
        write_request(writer, &self.shared, &frame, self.max_frame_bytes, budget).await?;
        match tokio::time::timeout_at(budget.deadline, response).await {
            Ok(Ok(Ok(response))) if response.error.is_some() => {
                Err(ClientError::Remote(remote_error(response.error)))
            }
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(ClientError::ConnectionClosed),
            Err(_) => {
                // 发出后连一帧都没收到才判定连接失效；其他请求有响应说明只是这个请求慢。
                // Only a connection silent since this send is presumed dead; other responses mean this request is
                // merely slow.
                if self.shared.frames_received.load(Ordering::Acquire) == frames_before {
                    self.shared.mark_unusable();
                }
                Err(ClientError::RequestTimeout)
            }
        }
    }
}

async fn read_responses(mut reader: OwnedReadHalf, shared: Arc<ConnectionShared>, maximum: usize) {
    let failure = loop {
        match read_message::<_, wire::ServerFrame>(&mut reader, maximum).await {
            Ok(Some(frame)) => match frame.body {
                Some(wire::server_frame::Body::Response(response)) => shared.complete(response),
                Some(wire::server_frame::Body::Hello(_)) => {
                    break ConnectionFailure::Unexpected("server repeated the handshake");
                }
                None => break ConnectionFailure::Unexpected("empty response frame"),
            },
            Ok(None) => break ConnectionFailure::Closed,
            Err(error) => break ConnectionFailure::from_protocol(&error),
        }
    };
    shared.fail(failure);
}

/// 可克隆的客户端句柄；克隆共享同一条连接及其在途上限。
/// Cloneable client handle; clones share one connection and its in-flight limit.
#[derive(Clone)]
pub struct DbProxyClient {
    connection: Arc<RwLock<Arc<ClientConnection>>>,
    reconnecting: Arc<Mutex<()>>,
    next_candidate: Arc<AtomicUsize>,
    config: ClientConfig,
}

/// 多连接客户端池；同一个 RecordKey 在每类连接中稳定路由，不同记录可以并行请求。
/// Multi-connection pool; one RecordKey is stable within each connection class while different
/// records run in parallel.
#[derive(Clone)]
pub struct DbProxyClientPool {
    read_clients: Arc<[DbProxyClient]>,
    write_clients: Arc<[DbProxyClient]>,
}

impl DbProxyClientPool {
    /// Create one shared connection class. This preserves the original ordering and connection
    /// count: reads and writes for the same routing key use the same TCP connection.
    pub async fn connect(config: ClientConfig, size: usize) -> Result<Self, ClientError> {
        let clients = Self::connect_clients(config, size, "client pool size is zero").await?;
        Ok(Self {
            read_clients: Arc::clone(&clients),
            write_clients: clients,
        })
    }

    /// Create independent read and write connection classes.
    ///
    /// A slow write, reconnect, or durable AOF acknowledgement can no longer hold the mutex of a
    /// read connection. Callers must still serialize game rules where required and use revision/CAS
    /// for correctness; this method only isolates transport head-of-line blocking.
    pub async fn connect_split(
        config: ClientConfig,
        read_size: usize,
        write_size: usize,
    ) -> Result<Self, ClientError> {
        if read_size == 0 {
            return Err(ClientError::InvalidConfig("read pool size is zero"));
        }
        if write_size == 0 {
            return Err(ClientError::InvalidConfig("write pool size is zero"));
        }
        let read_clients =
            Self::connect_clients(config.clone(), read_size, "read pool size is zero").await?;
        let write_clients =
            Self::connect_clients(config, write_size, "write pool size is zero").await?;
        Ok(Self {
            read_clients,
            write_clients,
        })
    }

    async fn connect_clients(
        config: ClientConfig,
        size: usize,
        zero_error: &'static str,
    ) -> Result<Arc<[DbProxyClient]>, ClientError> {
        if size == 0 {
            return Err(ClientError::InvalidConfig(zero_error));
        }
        let mut clients = Vec::with_capacity(size);
        for _ in 0..size {
            clients.push(DbProxyClient::connect(config.clone()).await?);
        }
        Ok(clients.into())
    }

    /// Total number of physical TCP connections owned by this pool.
    pub fn len(&self) -> usize {
        if Arc::ptr_eq(&self.read_clients, &self.write_clients) {
            self.read_clients.len()
        } else {
            self.read_clients.len() + self.write_clients.len()
        }
    }

    pub fn is_empty(&self) -> bool {
        self.read_clients.is_empty() || self.write_clients.is_empty()
    }

    pub fn read_len(&self) -> usize {
        self.read_clients.len()
    }

    pub fn write_len(&self) -> usize {
        self.write_clients.len()
    }

    pub fn is_split(&self) -> bool {
        !Arc::ptr_eq(&self.read_clients, &self.write_clients)
    }

    fn client_for_record<'a>(
        clients: &'a [DbProxyClient],
        record: &RecordKey,
    ) -> &'a DbProxyClient {
        let mut hasher = StableHasher::default();
        record.hash(&mut hasher);
        &clients[(hasher.finish() as usize) % clients.len()]
    }

    fn read_client(&self, record: &RecordKey) -> &DbProxyClient {
        Self::client_for_record(&self.read_clients, record)
    }

    fn write_client(&self, record: &RecordKey) -> &DbProxyClient {
        Self::client_for_record(&self.write_clients, record)
    }

    pub async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, ClientError> {
        self.read_client(record).load(record).await
    }

    pub async fn load_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, ClientError> {
        let first = records
            .first()
            .ok_or(ClientError::InvalidConfig("batch load records are empty"))?;
        self.read_client(first).load_multi(records).await
    }

    /// 显式缓存读取路由到同一读连接池；下限随请求传递。
    /// Route explicit cached reads through the read pool, carrying the fence.
    pub async fn load_cached(
        &self,
        record: &RecordKey,
        minimum: Option<Revision>,
    ) -> Result<Option<SnapshotEnvelope>, ClientError> {
        self.read_client(record).load_cached(record, minimum).await
    }

    pub async fn load_cached_multi(
        &self,
        records: &[RecordKey],
        minima: &[Revision],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, ClientError> {
        let first = records
            .first()
            .ok_or(ClientError::InvalidConfig("batch load records are empty"))?;
        self.read_client(first)
            .load_cached_multi(records, minima)
            .await
    }

    pub async fn save(&self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, ClientError> {
        self.write_client(&request.record).save(request).await
    }

    pub async fn save_with_lease_fences(
        &self,
        request: SnapshotWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<SnapshotWriteOutcome, ClientError> {
        self.write_client(&request.record)
            .save_with_lease_fences(request, lease_fences)
            .await
    }

    pub async fn save_multi(
        &self,
        requests: &[SnapshotWrite],
    ) -> Result<Vec<BatchSnapshotWriteOutcome>, ClientError> {
        let first = requests
            .first()
            .ok_or(ClientError::InvalidConfig("batch save writes are empty"))?;
        self.write_client(&first.record).save_multi(requests).await
    }

    pub async fn save_multi_with_lease_fences(
        &self,
        requests: &[SnapshotWrite],
        lease_fences: &[LeaseFenceToken],
    ) -> Result<Vec<BatchSnapshotWriteOutcome>, ClientError> {
        let first = requests
            .first()
            .ok_or(ClientError::InvalidConfig("batch save writes are empty"))?;
        self.write_client(&first.record)
            .save_multi_with_lease_fences(requests, lease_fences)
            .await
    }

    pub async fn enqueue_snapshot(&self, request: SnapshotWrite) -> Result<(), ClientError> {
        self.write_client(&request.record)
            .enqueue_snapshot(request)
            .await
    }

    pub async fn enqueue_multi_snapshot(
        &self,
        requests: &[SnapshotWrite],
    ) -> Result<Vec<BatchSnapshotEnqueueOutcome>, ClientError> {
        let first = requests
            .first()
            .ok_or(ClientError::InvalidConfig("batch enqueue writes are empty"))?;
        self.write_client(&first.record)
            .enqueue_multi_snapshot(requests)
            .await
    }

    pub async fn apply_transaction(
        &self,
        request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, ClientError> {
        self.write_client(&request.record)
            .apply_transaction(request)
            .await
    }

    pub async fn apply_transaction_with_lease_fences(
        &self,
        request: TransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<TransactionalWriteOutcome, ClientError> {
        self.write_client(&request.record)
            .apply_transaction_with_lease_fences(request, lease_fences)
            .await
    }

    pub async fn load_transaction(
        &self,
        operation_id: &str,
        record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, ClientError> {
        self.read_client(record)
            .load_transaction(operation_id, record)
            .await
    }

    pub async fn apply_multi_transaction(
        &self,
        request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWriteOutcome, ClientError> {
        self.write_client_for_operation(&request.operation_id)
            .apply_multi_transaction(request)
            .await
    }

    pub async fn apply_multi_transaction_with_lease_fences(
        &self,
        request: MultiRecordTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, ClientError> {
        self.write_client_for_operation(&request.operation_id)
            .apply_multi_transaction_with_lease_fences(request, lease_fences)
            .await
    }

    pub async fn load_multi_transaction(
        &self,
        operation_id: &str,
        records: &[RecordKey],
    ) -> Result<Option<MultiRecordTransactionReceipt>, ClientError> {
        self.read_client_for_operation(operation_id)
            .load_multi_transaction(operation_id, records)
            .await
    }

    pub async fn commit_records(
        &self,
        request: MultiRecordTransactionalWrite,
        effects: tiangz_dbproxy_core::CommitEffects,
    ) -> Result<MultiRecordTransactionalWriteOutcome, ClientError> {
        self.write_client_for_operation(&request.operation_id)
            .commit_records(request, effects)
            .await
    }

    pub async fn commit_records_with_lease_fences(
        &self,
        request: MultiRecordTransactionalWrite,
        effects: tiangz_dbproxy_core::CommitEffects,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, ClientError> {
        self.write_client_for_operation(&request.operation_id)
            .commit_records_with_lease_fences(request, effects, lease_fences)
            .await
    }

    pub async fn load_trade(&self, trade_id: &str) -> Result<Option<TradeEnvelope>, ClientError> {
        self.read_client_for_operation(trade_id)
            .load_trade(trade_id)
            .await
    }

    pub async fn apply_trade_transaction(
        &self,
        request: TradeTransaction,
    ) -> Result<TradeTransactionOutcome, ClientError> {
        self.write_client_for_operation(&request.operation_id)
            .apply_trade_transaction(request)
            .await
    }

    pub async fn load_trade_transaction(
        &self,
        operation_id: &str,
        trade_id: &str,
    ) -> Result<Option<TradeReceipt>, ClientError> {
        self.read_client_for_operation(operation_id)
            .load_trade_transaction(operation_id, trade_id)
            .await
    }

    pub fn supports_producer_watermark(&self) -> bool {
        self.write_clients
            .iter()
            .chain(self.read_clients.iter())
            .all(DbProxyClient::supports_producer_watermark)
    }

    pub async fn open_producer_stream(
        &self,
        request: OpenProducerStreamRequest,
    ) -> Result<ProducerStreamState, ClientError> {
        self.write_client_for_operation(&request.producer_id)
            .open_producer_stream(request)
            .await
    }

    pub async fn write_producer_multi_transaction(
        &self,
        request: ProducerMultiTransactionalWrite,
    ) -> Result<ProducerMultiTransactionOutcome, ClientError> {
        self.write_client_for_operation(&request.producer_id)
            .write_producer_multi_transaction(request)
            .await
    }

    pub async fn write_producer_multi_transaction_with_lease_fences(
        &self,
        request: ProducerMultiTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<ProducerMultiTransactionOutcome, ClientError> {
        self.write_client_for_operation(&request.producer_id)
            .write_producer_multi_transaction_with_lease_fences(request, lease_fences)
            .await
    }

    pub async fn get_producer_stream_result(
        &self,
        request: GetProducerStreamResultRequest,
    ) -> Result<Option<ProducerStreamResultRecord>, ClientError> {
        self.read_client_for_operation(&request.producer_id)
            .get_producer_stream_result(request)
            .await
    }

    pub async fn skip_producer_stream_seq(
        &self,
        request: SkipProducerStreamSeqRequest,
    ) -> Result<SkipProducerSeqOutcome, ClientError> {
        self.write_client_for_operation(&request.producer_id)
            .skip_producer_stream_seq(request)
            .await
    }

    pub async fn advance_producer_watermark(
        &self,
        request: AdvanceProducerWatermarkRequest,
    ) -> Result<ProducerWatermarkAdvanceOutcome, ClientError> {
        self.write_client_for_operation(&request.producer_id)
            .advance_producer_watermark(request)
            .await
    }

    pub async fn seal_producer_epoch(
        &self,
        request: SealProducerEpochRequest,
    ) -> Result<ProducerEpochSealOutcome, ClientError> {
        self.write_client_for_operation(&request.producer_id)
            .seal_producer_epoch(request)
            .await
    }

    pub async fn rotate_producer_stream_era(
        &self,
        request: RotateProducerStreamEraRequest,
    ) -> Result<RotateProducerStreamEraOutcome, ClientError> {
        self.write_client_for_operation("producer-stream-era")
            .rotate_producer_stream_era(request)
            .await
    }

    pub fn supports_lease_fencing(&self) -> bool {
        self.write_clients
            .iter()
            .chain(self.read_clients.iter())
            .all(DbProxyClient::supports_lease_fencing)
    }

    pub async fn acquire_lease(
        &self,
        request: AcquireLeaseRequest,
    ) -> Result<LeaseMutationOutcome, ClientError> {
        let route_key = format!("{}/{}", request.resource_type, request.resource_id);
        self.write_client_for_operation(&route_key)
            .acquire_lease(request)
            .await
    }

    pub async fn activate_lease(
        &self,
        request: ActivateLeaseRequest,
    ) -> Result<LeaseMutationOutcome, ClientError> {
        let route_key = format!("{}/{}", request.resource_type, request.resource_id);
        self.write_client_for_operation(&route_key)
            .activate_lease(request)
            .await
    }

    pub async fn renew_lease(
        &self,
        request: RenewLeaseRequest,
    ) -> Result<LeaseMutationOutcome, ClientError> {
        let route_key = format!("{}/{}", request.resource_type, request.resource_id);
        self.write_client_for_operation(&route_key)
            .renew_lease(request)
            .await
    }

    pub async fn release_lease(
        &self,
        request: ReleaseLeaseRequest,
    ) -> Result<LeaseMutationOutcome, ClientError> {
        let route_key = format!("{}/{}", request.resource_type, request.resource_id);
        self.write_client_for_operation(&route_key)
            .release_lease(request)
            .await
    }

    pub async fn get_lease(
        &self,
        request: GetLeaseRequest,
    ) -> Result<GetLeaseOutcome, ClientError> {
        let route_key = format!("{}/{}", request.resource_type, request.resource_id);
        self.read_client_for_operation(&route_key)
            .get_lease(request)
            .await
    }

    pub async fn rotate_lease_authority_era(
        &self,
        request: RotateLeaseAuthorityEraRequest,
    ) -> Result<RotateLeaseAuthorityEraOutcome, ClientError> {
        self.write_client_for_operation("lease-authority-era")
            .rotate_lease_authority_era(request)
            .await
    }

    fn client_for_operation<'a>(
        clients: &'a [DbProxyClient],
        operation_id: &str,
    ) -> &'a DbProxyClient {
        let mut hasher = StableHasher::default();
        operation_id.hash(&mut hasher);
        &clients[(hasher.finish() as usize) % clients.len()]
    }

    fn read_client_for_operation(&self, operation_id: &str) -> &DbProxyClient {
        Self::client_for_operation(&self.read_clients, operation_id)
    }

    fn write_client_for_operation(&self, operation_id: &str) -> &DbProxyClient {
        Self::client_for_operation(&self.write_clients, operation_id)
    }
}

impl DbProxyClient {
    /// 连接并完成版本、指纹和令牌握手。
    /// Connect and complete protocol-version, fingerprint, and token negotiation.
    pub async fn connect(config: ClientConfig) -> Result<Self, ClientError> {
        let candidates = config.endpoint_candidates()?;
        let mut last_error = None;
        let mut last_rejection = None;
        for endpoint_index in 0..candidates.len() {
            match Self::connect_observed(&config, endpoint_index, config.connect_timeout).await {
                Ok(connection) => {
                    let next = (endpoint_index + 1) % candidates.len();
                    return Ok(Self {
                        connection: Arc::new(RwLock::new(Arc::new(connection))),
                        reconnecting: Arc::new(Mutex::new(())),
                        next_candidate: Arc::new(AtomicUsize::new(next)),
                        config,
                    });
                }
                Err(error) if is_endpoint_unavailable(&error) => last_error = Some(error),
                Err(error) if is_candidate_handshake_rejection(&error) => {
                    last_rejection = Some(error)
                }
                Err(error) => return Err(error),
            }
        }
        Err(last_rejection
            .or(last_error)
            .unwrap_or(ClientError::ConnectionClosed))
    }

    async fn connect_observed(
        config: &ClientConfig,
        endpoint_index: usize,
        attempt_timeout: Duration,
    ) -> Result<ClientConnection, ClientError> {
        let started_at = Instant::now();
        let result = Self::connect_single(config, endpoint_index, attempt_timeout).await;
        if let Some(observer) = &config.observer {
            observer.connection_attempt(
                endpoint_index,
                started_at.elapsed(),
                connection_outcome(&result),
            );
        }
        result
    }

    async fn connect_single(
        config: &ClientConfig,
        endpoint_index: usize,
        attempt_timeout: Duration,
    ) -> Result<ClientConnection, ClientError> {
        let candidates = config.endpoint_candidates()?;
        let endpoint = candidates
            .get(endpoint_index)
            .ok_or(ClientError::InvalidConfig("endpoint index is invalid"))?;
        if config.endpoint.trim().is_empty() {
            return Err(ClientError::InvalidConfig("endpoint is empty"));
        }
        if !(16..=MAX_AUTH_TOKEN_BYTES).contains(&config.auth_token.len()) {
            return Err(ClientError::InvalidConfig(
                "auth token length is outside 16..=512 bytes",
            ));
        }
        if config.client_name.trim().is_empty() || config.client_name.len() > MAX_CLIENT_NAME_BYTES
        {
            return Err(ClientError::InvalidConfig(
                "client name is empty or too long",
            ));
        }
        if config.max_frame_bytes == 0 {
            return Err(ClientError::InvalidConfig("max frame bytes is zero"));
        }
        if !(1..=Semaphore::MAX_PERMITS).contains(&config.max_in_flight) {
            return Err(ClientError::InvalidConfig(
                "max in-flight requests is outside the supported range",
            ));
        }
        tiangz_dbproxy_protocol::validate_capability_list(
            &config.required_capabilities,
            "client.required_capabilities",
        )?;
        RequestBudget::new(config.request_timeout)?;

        let deadline = tokio::time::Instant::now() + attempt_timeout;
        let mut stream = tokio::time::timeout_at(deadline, TcpStream::connect(endpoint))
            .await
            .map_err(|_| ClientError::ConnectTimeout)?
            .map_err(ProtocolError::from)?;
        stream.set_nodelay(true).map_err(ProtocolError::from)?;

        let hello = wire::ClientFrame {
            body: Some(wire::client_frame::Body::Hello(wire::ClientHello {
                protocol_version: PROTOCOL_VERSION,
                protocol_fingerprint: PROTOCOL_FINGERPRINT.to_string(),
                auth_token: config.auth_token.clone(),
                client_name: config.client_name.clone(),
                capabilities: vec![
                    PRODUCER_WATERMARK_CAPABILITY.to_string(),
                    LEASE_FENCING_CAPABILITY.to_string(),
                ],
                required_capabilities: config.required_capabilities.clone(),
            })),
        };
        tokio::time::timeout_at(
            deadline,
            write_message(&mut stream, &hello, config.max_frame_bytes),
        )
        .await
        .map_err(|_| ClientError::ConnectTimeout)??;
        let frame = tokio::time::timeout_at(
            deadline,
            read_message::<_, wire::ServerFrame>(&mut stream, config.max_frame_bytes),
        )
        .await
        .map_err(|_| ClientError::ConnectTimeout)??
        .ok_or(ClientError::ConnectionClosed)?;
        let wire::server_frame::Body::Hello(hello) = frame
            .body
            .ok_or(ClientError::UnexpectedResponse("empty handshake frame"))?
        else {
            return Err(ClientError::UnexpectedResponse(
                "server sent a response before handshake",
            ));
        };
        if !hello.accepted {
            return Err(ClientError::Remote(remote_error(hello.error)));
        }
        if hello.protocol_version != PROTOCOL_VERSION
            || hello.protocol_fingerprint != PROTOCOL_FINGERPRINT
            || !hello.supports_outbox_relay
        {
            return Err(ClientError::UnexpectedResponse(
                "server accepted a different protocol",
            ));
        }
        tiangz_dbproxy_protocol::validate_capability_list(
            &hello.capabilities,
            "server_hello.capabilities",
        )?;
        let server_capabilities: HashSet<String> = hello.capabilities.into_iter().collect();
        if let Some(missing) = config
            .required_capabilities
            .iter()
            .find(|cap| !server_capabilities.contains(*cap))
        {
            return Err(ClientError::Remote(RemoteError {
                code: wire::ErrorCode::UnsupportedCapability,
                message: format!(
                    "DBProxy server does not advertise required capability: {missing}"
                ),
                actual_revision: None,
            }));
        }

        Ok(ClientConnection::new(
            stream,
            endpoint_index,
            config,
            server_capabilities,
        ))
    }

    fn current(&self) -> Arc<ClientConnection> {
        Arc::clone(
            &self
                .connection
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    #[cfg(test)]
    async fn call_once(
        &self,
        body: wire::request_envelope::Body,
    ) -> Result<wire::ResponseEnvelope, ClientError> {
        self.call_attempt(body, &mut RequestBudget::new(self.config.request_timeout)?)
            .await
    }

    /// 一次物理尝试复用逻辑预算，并为已结束尝试记录原有观测字段。 / Reuses the logical budget and records compatible timing for one completed attempt.
    async fn call_attempt(
        &self,
        body: wire::request_envelope::Body,
        budget: &mut RequestBudget,
    ) -> Result<wire::ResponseEnvelope, ClientError> {
        let operation = request_operation(&body);
        let started_at = Instant::now();
        let connection = self.current();
        let mut queue_wait = Duration::ZERO;
        let result = connection
            .exchange(body, started_at, &mut queue_wait, budget)
            .await;
        if let Some(observer) = &self.config.observer {
            observer.request_attempt_timed(
                connection.endpoint_index,
                operation,
                ClientRequestTiming {
                    queue_wait,
                    exchange: started_at.elapsed().saturating_sub(queue_wait),
                },
                request_outcome(&result),
            );
        }
        result
    }

    #[cfg(test)]
    async fn call(
        &self,
        budget: RequestBudget,
        body: wire::request_envelope::Body,
    ) -> Result<wire::ResponseEnvelope, ClientError> {
        self.call_parsed(budget, body, Ok).await
    }

    async fn call_parsed<T, F>(
        &self,
        mut budget: RequestBudget,
        body: wire::request_envelope::Body,
        parse: F,
    ) -> Result<T, ClientError>
    where
        F: FnOnce(wire::ResponseEnvelope) -> Result<T, ClientError>,
    {
        let mutating = is_mutating_request(&body);
        match self.call_attempt(body.clone(), &mut budget).await {
            Ok(response) => parse(response),
            Err(first_error) if is_reconnectable(&first_error) => {
                // 仅在“可能修改状态的写类请求且首次尝试已开始写帧”时，才需保留“原写入结果未知”语义；
                // 只读请求或首次未发帧时，应如实透传备用节点的明确拒绝或响应错误。
                // Only state-mutating requests that started writing on the first attempt have an
                // unknown commit outcome; read-only requests and unsent first attempts must surface
                // the fallback endpoint's explicit rejection verbatim.
                let first_may_have_sent = budget.may_have_sent();
                let first_write_may_have_sent = mutating && first_may_have_sent;
                budget.check()?;
                let reconnect_result = tokio::time::timeout_at(
                    budget.deadline,
                    self.reconnect_next_inner(budget.deadline),
                )
                .await
                .map_err(|_| budget.timeout_error())?;
                if let Err(reconnect_error) = reconnect_result {
                    budget.check()?;
                    // 若首次写类尝试已开始写帧，禁止用任何候选节点的重连失败掩盖“原写入结果未知”语义。
                    // Never mask an already-sent mutating write's unknown outcome with a fallback reconnect failure.
                    return match reconnect_error {
                        ReconnectError::BudgetExhausted => Err(budget.timeout_error()),
                        ReconnectError::Failed(_) if first_write_may_have_sent => Err(first_error),
                        ReconnectError::Failed(error) => Err(error),
                    };
                }
                match self.call_attempt(body, &mut budget).await.and_then(parse) {
                    Ok(response) => Ok(response),
                    Err(ClientError::RequestNotSentTimeout) if first_may_have_sent => {
                        Err(ClientError::RequestTimeout)
                    }
                    Err(
                        ClientError::ConnectTimeout
                        | ClientError::ConnectionUnusable
                        | ClientError::InvalidConfig(_)
                        | ClientError::Protocol(_)
                        | ClientError::UnexpectedResponse(_)
                        | ClientError::Remote(RemoteError {
                            code:
                                wire::ErrorCode::Unauthorized
                                | wire::ErrorCode::ProtocolMismatch
                                | wire::ErrorCode::UnsupportedCapability
                                | wire::ErrorCode::InvalidRequest,
                            ..
                        }),
                    ) if first_write_may_have_sent => Err(first_error),
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    /// 当前连接失效时换到下一个候选地址；保留轮询游标并按所有剩余候选均分连接超时，防止挂起节点永久阻断后续或已恢复的原候选。
    /// Replace an unusable connection with the next candidate; advances a persistent failover cursor and
    /// splits remaining budget across all remaining candidates so one hung endpoint cannot starve later or recovered endpoints.
    #[cfg(test)]
    async fn reconnect_next(&self, deadline: tokio::time::Instant) -> Result<(), ClientError> {
        self.reconnect_next_inner(deadline)
            .await
            .map_err(|error| match error {
                ReconnectError::BudgetExhausted => ClientError::ConnectTimeout,
                ReconnectError::Failed(error) => error,
            })
    }

    async fn reconnect_next_inner(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<(), ReconnectError> {
        let candidates = self
            .config
            .endpoint_candidates()
            .map_err(ReconnectError::Failed)?;
        let _reconnecting = self.reconnecting.lock().await;
        let current = self.current();
        // 并发失败者可能排在成功重连者后面，不要再替换已修复的连接。
        // A concurrent caller may already have repaired this shared connection.
        if current.shared.usable() {
            return Ok(());
        }
        let current_index = current.endpoint_index;
        let start_index = self.next_candidate.load(Ordering::Acquire) % candidates.len();
        let order: Vec<usize> = (0..candidates.len())
            .map(|step| (start_index + step) % candidates.len())
            .collect();
        let mut last_error = None;
        let mut last_rejection = None;
        let mut slice_clamped_timeout = false;
        for (step, &endpoint_index) in order.iter().enumerate() {
            // 先推进游标再等待建连：即便在挂起节点上被外层预算取消，下一次重连也会从后续候选继续。
            // Advance cursor before awaiting so budget cancellation on a hung endpoint advances to the next candidate.
            self.next_candidate
                .store((endpoint_index + 1) % candidates.len(), Ordering::Release);
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(ReconnectError::BudgetExhausted);
            }
            let remaining_for_slice = (order.len() - step) as u32;
            let slice = remaining
                .checked_div(remaining_for_slice)
                .unwrap_or(remaining)
                .max(Duration::from_millis(25))
                .min(remaining);
            let attempt_timeout = self.config.connect_timeout.min(slice);
            match Self::connect_observed(&self.config, endpoint_index, attempt_timeout).await {
                Ok(next) => {
                    *self
                        .connection
                        .write()
                        .unwrap_or_else(PoisonError::into_inner) = Arc::new(next);
                    if let Some(observer) = &self.config.observer {
                        observer.endpoint_failover(current_index, endpoint_index);
                    }
                    return Ok(());
                }
                Err(error) if is_endpoint_unavailable(&error) => {
                    if matches!(error, ClientError::ConnectTimeout)
                        && slice < self.config.connect_timeout
                    {
                        slice_clamped_timeout = true;
                    }
                    last_error = Some(error);
                }
                Err(error) if is_candidate_handshake_rejection(&error) => {
                    last_rejection = Some(error);
                }
                Err(error) => return Err(ReconnectError::Failed(error)),
            }
        }
        if let Some(rejection) = last_rejection {
            return Err(ReconnectError::Failed(rejection));
        }
        if slice_clamped_timeout {
            return Err(ReconnectError::BudgetExhausted);
        }
        Err(ReconnectError::Failed(
            last_error.unwrap_or(ClientError::ConnectionClosed),
        ))
    }

    /// 默认读取主库已提交状态，失败不回退旧缓存。
    /// Read committed primary state by default; never fall back to stale cache.
    pub async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, ClientError> {
        self.load_with_options(record, false, None).await
    }

    /// 显式允许旧缓存；可选版本下限不满足时回源主库。
    /// Opt into stale cache, falling back to the primary when the fence is unmet.
    pub async fn load_cached(
        &self,
        record: &RecordKey,
        min_revision: Option<Revision>,
    ) -> Result<Option<SnapshotEnvelope>, ClientError> {
        self.load_with_options(record, true, min_revision).await
    }

    async fn load_with_options(
        &self,
        record: &RecordKey,
        allow_stale: bool,
        min_revision: Option<Revision>,
    ) -> Result<Option<SnapshotEnvelope>, ClientError> {
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::LoadSnapshot(wire::LoadSnapshotRequest {
                record: Some(record.into()),
                allow_stale,
                min_revision: min_revision.map(|r| r.0),
            }),
            |response| {
                let Some(wire::response_envelope::Body::LoadSnapshot(result)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "load returned another response type",
                    ));
                };
                let snapshot: Option<SnapshotEnvelope> = result
                    .snapshot
                    .map(TryInto::try_into)
                    .transpose()
                    .map_err(ClientError::from)?;
                if snapshot
                    .as_ref()
                    .is_some_and(|snapshot| &snapshot.record != record)
                {
                    return Err(ClientError::UnexpectedResponse(
                        "load snapshot identity mismatch",
                    ));
                }
                Ok(snapshot)
            },
        )
        .await
    }

    pub async fn load_multi(
        &self,
        records: &[RecordKey],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, ClientError> {
        self.load_multi_with_options(records, false, &[]).await
    }

    /// 批量缓存读取；下限为空或逐项对应，零表示无下限。
    /// Batch cache read; fences are empty or aligned, with zero meaning no fence.
    pub async fn load_cached_multi(
        &self,
        records: &[RecordKey],
        min_revisions: &[Revision],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, ClientError> {
        self.load_multi_with_options(records, true, min_revisions)
            .await
    }

    async fn load_multi_with_options(
        &self,
        records: &[RecordKey],
        allow_stale: bool,
        min_revisions: &[Revision],
    ) -> Result<Vec<Option<SnapshotEnvelope>>, ClientError> {
        let budget = RequestBudget::new(self.config.request_timeout)?;
        if !min_revisions.is_empty() && min_revisions.len() != records.len() {
            return Err(ClientError::InvalidConfig(
                "revision fences must match records",
            ));
        }
        if records.is_empty() || records.len() > MAX_BATCH_LOAD_RECORDS {
            return Err(ClientError::InvalidConfig(
                "batch load size is outside the protocol limit",
            ));
        }
        if records.iter().collect::<HashSet<_>>().len() != records.len() {
            return Err(ClientError::InvalidConfig(
                "batch load records contain duplicates",
            ));
        }
        self.call_parsed(
            budget,
            wire::request_envelope::Body::LoadMultiSnapshot(wire::LoadMultiSnapshotRequest {
                records: records.iter().map(Into::into).collect(),
                allow_stale,
                min_revisions: min_revisions.iter().map(|r| r.0).collect(),
            }),
            |response| {
                let Some(wire::response_envelope::Body::LoadMultiSnapshot(result)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "batch load returned another response type",
                    ));
                };
                if result.entries.len() != records.len() {
                    return Err(ClientError::UnexpectedResponse(
                        "batch load returned a mismatched result count",
                    ));
                }
                result
                    .entries
                    .into_iter()
                    .zip(records)
                    .map(|(entry, expected)| {
                        let snapshot = entry
                            .snapshot
                            .map(TryInto::try_into)
                            .transpose()
                            .map_err(ClientError::from)?;
                        if snapshot
                            .as_ref()
                            .is_some_and(|snapshot: &SnapshotEnvelope| &snapshot.record != expected)
                        {
                            return Err(ClientError::UnexpectedResponse(
                                "batch load snapshot identity mismatch",
                            ));
                        }
                        Ok(snapshot)
                    })
                    .collect()
            },
        )
        .await
    }

    pub async fn save(&self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, ClientError> {
        self.save_with_lease_fences(request, &[]).await
    }

    /// 携带可选租约凭证执行单条快照保存；若携带非空凭证而服务端未协商 `lease_fencing_v1`，客户端先安全拒收。
    /// Saves a snapshot with optional same-transaction `LeaseFenceToken` enforcement.
    pub async fn save_with_lease_fences(
        &self,
        request: SnapshotWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<SnapshotWriteOutcome, ClientError> {
        let wire_fences = if lease_fences.is_empty() {
            Vec::new()
        } else {
            self.require_lease_fencing_support()?;
            let normalized = normalize_lease_fences(lease_fences).map_err(ProtocolError::from)?;
            to_wire_lease_fences(&normalized)
        };
        let budget = RequestBudget::new(self.config.request_timeout)?;
        let expected_revision = request.expected_revision;
        let mut wire_req: wire::SaveSnapshotRequest = (&request).into();
        wire_req.lease_fences = wire_fences;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::SaveSnapshot(wire_req),
            |response| {
                let Some(wire::response_envelope::Body::SaveSnapshot(result)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "save returned another response type",
                    ));
                };
                snapshot_write_outcome(result, expected_revision)
            },
        )
        .await
    }

    pub async fn save_multi(
        &self,
        requests: &[SnapshotWrite],
    ) -> Result<Vec<BatchSnapshotWriteOutcome>, ClientError> {
        self.save_multi_with_lease_fences(requests, &[]).await
    }

    /// 携带可选批级租约凭证执行批量快照保存。
    /// Saves a snapshot batch with optional batch-level same-transaction `LeaseFenceToken` enforcement.
    pub async fn save_multi_with_lease_fences(
        &self,
        requests: &[SnapshotWrite],
        lease_fences: &[LeaseFenceToken],
    ) -> Result<Vec<BatchSnapshotWriteOutcome>, ClientError> {
        let wire_fences = if lease_fences.is_empty() {
            Vec::new()
        } else {
            self.require_lease_fencing_support()?;
            let normalized = normalize_lease_fences(lease_fences).map_err(ProtocolError::from)?;
            to_wire_lease_fences(&normalized)
        };
        let budget = RequestBudget::new(self.config.request_timeout)?;
        validate_snapshot_write_batch(requests)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::SaveMultiSnapshot(wire::SaveMultiSnapshotRequest {
                writes: requests.iter().map(Into::into).collect(),
                lease_fences: wire_fences,
            }),
            |response| {
                let Some(wire::response_envelope::Body::SaveMultiSnapshot(result)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "batch save returned another response type",
                    ));
                };
                if result.entries.len() != requests.len() {
                    return Err(ClientError::UnexpectedResponse(
                        "batch save returned a mismatched result count",
                    ));
                }
                result
                    .entries
                    .into_iter()
                    .zip(requests)
                    .map(|(entry, request)| match (entry.result, entry.error) {
                        (Some(result), None) => {
                            snapshot_write_outcome(result, request.expected_revision).map(Ok)
                        }
                        (None, Some(error)) => Ok(Err(remote_error(Some(error)))),
                        _ => Err(ClientError::UnexpectedResponse(
                            "batch save entry has an invalid result shape",
                        )),
                    })
                    .collect()
            },
        )
        .await
    }

    /// 把允许回退的普通快照写入 Redis 持久积压；成功只表示 backlog 已接收，
    /// 不表示 PostgreSQL 已完成。Enqueue a rollback-tolerant snapshot. Success means the durable
    /// backlog accepted it, not that PostgreSQL has already committed it.
    pub async fn enqueue_snapshot(&self, request: SnapshotWrite) -> Result<(), ClientError> {
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::EnqueueSnapshot(wire::EnqueueSnapshotRequest {
                write: Some((&request).into()),
            }),
            |response| {
                let Some(wire::response_envelope::Body::EnqueueSnapshot(result)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "enqueue returned another response type",
                    ));
                };
                if !result.accepted {
                    return Err(ClientError::UnexpectedResponse(
                        "enqueue returned accepted=false without an error",
                    ));
                }
                Ok(())
            },
        )
        .await
    }

    pub async fn enqueue_multi_snapshot(
        &self,
        requests: &[SnapshotWrite],
    ) -> Result<Vec<BatchSnapshotEnqueueOutcome>, ClientError> {
        let budget = RequestBudget::new(self.config.request_timeout)?;
        validate_snapshot_write_batch(requests)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::EnqueueMultiSnapshot(wire::EnqueueMultiSnapshotRequest {
                writes: requests.iter().map(Into::into).collect(),
            }),
            |response| {
                let Some(wire::response_envelope::Body::EnqueueMultiSnapshot(result)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "batch enqueue returned another response type",
                    ));
                };
                if result.entries.len() != requests.len() {
                    return Err(ClientError::UnexpectedResponse(
                        "batch enqueue returned a mismatched result count",
                    ));
                }
                result
                    .entries
                    .into_iter()
                    .map(|entry| match (entry.accepted, entry.error) {
                        (true, None) => Ok(Ok(())),
                        (false, Some(error)) => Ok(Err(remote_error(Some(error)))),
                        _ => Err(ClientError::UnexpectedResponse(
                            "batch enqueue entry has an invalid result shape",
                        )),
                    })
                    .collect()
            },
        )
        .await
    }

    pub async fn apply_transaction(
        &self,
        request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, ClientError> {
        self.apply_transaction_with_lease_fences(request, &[]).await
    }

    /// 携带可选租约凭证执行单记录事务写入。
    /// Applies a single-record transactional write with optional same-transaction `LeaseFenceToken` enforcement.
    pub async fn apply_transaction_with_lease_fences(
        &self,
        request: TransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<TransactionalWriteOutcome, ClientError> {
        let wire_fences = if lease_fences.is_empty() {
            Vec::new()
        } else {
            self.require_lease_fencing_support()?;
            let normalized = normalize_lease_fences(lease_fences).map_err(ProtocolError::from)?;
            to_wire_lease_fences(&normalized)
        };
        let budget = RequestBudget::new(self.config.request_timeout)?;
        let expected_new_revision = request
            .expected_revision
            .0
            .checked_add(1)
            .ok_or(ClientError::InvalidConfig("expected revision overflow"))?;
        let mut wire_req: wire::ApplyTransactionRequest = (&request).into();
        wire_req.lease_fences = wire_fences;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::ApplyTransaction(wire_req),
            |response| {
                let Some(wire::response_envelope::Body::ApplyTransaction(result)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "transaction returned another response type",
                    ));
                };
                if result.new_revision != expected_new_revision {
                    return Err(ClientError::UnexpectedResponse(
                        "transaction returned an unexpected revision",
                    ));
                }
                match wire::WriteDisposition::try_from(result.disposition).ok() {
                    Some(wire::WriteDisposition::Applied) => {
                        Ok(TransactionalWriteOutcome::Applied {
                            new_revision: Revision(result.new_revision),
                            result: result.result,
                        })
                    }
                    Some(wire::WriteDisposition::Duplicate) => {
                        Ok(TransactionalWriteOutcome::Duplicate {
                            new_revision: Revision(result.new_revision),
                            result: result.result,
                        })
                    }
                    _ => Err(ClientError::UnexpectedResponse(
                        "transaction returned an invalid disposition",
                    )),
                }
            },
        )
        .await
    }

    /// 查询一次已经提交的事务结果；只用于恢复“提交成功但调用方未收到响应”的窄窗口。
    /// Load a committed transaction result to recover the narrow window where
    /// storage committed but the caller did not receive the response.
    pub async fn load_transaction(
        &self,
        operation_id: &str,
        record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, ClientError> {
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::LoadTransaction(wire::LoadTransactionRequest {
                operation_id: operation_id.to_string(),
                record: Some(record.into()),
            }),
            |response| {
                let Some(wire::response_envelope::Body::LoadTransaction(result)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "transaction lookup returned another response type",
                    ));
                };
                let Some(receipt) = result.receipt else {
                    return Ok(None);
                };
                let receipt_record: RecordKey = receipt
                    .record
                    .ok_or(ClientError::UnexpectedResponse(
                        "transaction receipt is missing its record",
                    ))?
                    .try_into()?;
                if receipt.operation_id != operation_id
                    || &receipt_record != record
                    || receipt.new_revision == 0
                {
                    return Err(ClientError::UnexpectedResponse(
                        "transaction receipt identity mismatch",
                    ));
                }
                Ok(Some(TransactionReceipt {
                    operation_id: receipt.operation_id,
                    record: receipt_record,
                    new_revision: Revision(receipt.new_revision),
                    result: receipt.result,
                }))
            },
        )
        .await
    }

    /// 返回当前已连接的服务端是否协商启用了 `producer_watermark_v1` 能力。
    /// Returns true if the connected server advertised `producer_watermark_v1`.
    pub fn supports_producer_watermark(&self) -> bool {
        self.current()
            .supports_capability(PRODUCER_WATERMARK_CAPABILITY)
    }

    fn require_producer_watermark_support(&self) -> Result<(), ClientError> {
        if !self.supports_producer_watermark() {
            return Err(ClientError::Remote(RemoteError {
                code: wire::ErrorCode::UnsupportedCapability,
                message: format!(
                    "DBProxy server does not support capability {PRODUCER_WATERMARK_CAPABILITY}"
                ),
                actual_revision: None,
            }));
        }
        Ok(())
    }

    /// 打开或接管生产者水位线流（按 `owner_epoch` 鉴权并持久分配/返回活动 `epoch` 与 `retired_through`）。
    /// Opens or takes over a producer watermark stream.
    pub async fn open_producer_stream(
        &self,
        request: OpenProducerStreamRequest,
    ) -> Result<ProducerStreamState, ClientError> {
        self.require_producer_watermark_support()?;
        request.validate_persisted().map_err(ProtocolError::from)?;
        let expected_producer_id = request.producer_id.clone();
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::OpenProducerStream((&request).into()),
            move |response| {
                let Some(wire::response_envelope::Body::OpenProducerStream(reply)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "open_producer_stream returned another response type",
                    ));
                };
                let state: ProducerStreamState = reply
                    .stream
                    .ok_or(ClientError::UnexpectedResponse(
                        "open_producer_stream response missing stream state",
                    ))?
                    .try_into()
                    .map_err(ClientError::from)?;
                if state.producer_id != expected_producer_id {
                    return Err(ClientError::UnexpectedResponse(
                        "open_producer_stream producer_id mismatch",
                    ));
                }
                Ok(state)
            },
        )
        .await
    }

    /// 在生产者水位线流内原子提交多记录事务，并在服务端核对规范化 `request_digest`。
    /// Atomically writes a multi-record transaction inside a producer watermark stream.
    pub async fn write_producer_multi_transaction(
        &self,
        request: ProducerMultiTransactionalWrite,
    ) -> Result<ProducerMultiTransactionOutcome, ClientError> {
        self.write_producer_multi_transaction_with_lease_fences(request, &[])
            .await
    }

    /// 携带可选租约凭证在生产者水位线流内原子提交多记录事务。
    /// Atomically writes a lease-fenced multi-record transaction inside a producer watermark stream.
    pub async fn write_producer_multi_transaction_with_lease_fences(
        &self,
        request: ProducerMultiTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<ProducerMultiTransactionOutcome, ClientError> {
        self.require_producer_watermark_support()?;
        let wire_fences = if lease_fences.is_empty() {
            Vec::new()
        } else {
            self.require_lease_fencing_support()?;
            let normalized = normalize_lease_fences(lease_fences).map_err(ProtocolError::from)?;
            to_wire_lease_fences(&normalized)
        };
        let budget = RequestBudget::new(self.config.request_timeout)?;
        if request.writes.is_empty() || request.writes.len() > MAX_TRANSACTION_RECORDS {
            return Err(ClientError::InvalidConfig(
                "producer multi-record transaction size is outside the protocol limit",
            ));
        }
        request.validate_persisted().map_err(ProtocolError::from)?;
        let expected_operation_id = request.operation_id().map_err(ProtocolError::from)?;
        let expected_revisions = request
            .writes
            .iter()
            .map(|write| {
                let next = write
                    .expected_revision
                    .0
                    .checked_add(1)
                    .ok_or(ClientError::InvalidConfig("expected revision overflow"))?;
                Ok((write.record.clone(), Revision(next)))
            })
            .collect::<Result<HashMap<_, _>, ClientError>>()?;
        let expected_result = request.result.clone();
        let mut wire_req: wire::WriteProducerMultiTransactionRequest = (&request).into();
        wire_req.lease_fences = wire_fences;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::WriteProducerMultiTransaction(wire_req),
            move |response| {
                let Some(wire::response_envelope::Body::WriteProducerMultiTransaction(reply)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "write_producer_multi_transaction returned another response type",
                    ));
                };
                let outcome: ProducerMultiTransactionOutcome =
                    reply.try_into().map_err(ClientError::from)?;
                match &outcome {
                    ProducerMultiTransactionOutcome::Applied {
                        operation_id,
                        records,
                        result,
                    }
                    | ProducerMultiTransactionOutcome::Duplicate {
                        operation_id,
                        records,
                        result,
                    } => {
                        if operation_id != &expected_operation_id
                            || result != &expected_result
                            || records.len() != expected_revisions.len()
                            || records.iter().any(|item| {
                                expected_revisions.get(&item.record) != Some(&item.new_revision)
                            })
                        {
                            return Err(ClientError::UnexpectedResponse(
                                "write_producer_multi_transaction receipt mismatch",
                            ));
                        }
                    }
                    ProducerMultiTransactionOutcome::Skipped { operation_id, .. } => {
                        if operation_id != &expected_operation_id {
                            return Err(ClientError::UnexpectedResponse(
                                "write_producer_multi_transaction skipped operation_id mismatch",
                            ));
                        }
                    }
                }
                Ok(outcome)
            },
        )
        .await
    }

    /// 按身份查询生产者流中某序号结果；已封代次或 `seq <= W` 返回 `OPERATION_EXPIRED`。
    /// Queries one `(epoch, seq)` result in a producer stream; retired/sealed returns `OPERATION_EXPIRED`.
    pub async fn get_producer_stream_result(
        &self,
        request: GetProducerStreamResultRequest,
    ) -> Result<Option<ProducerStreamResultRecord>, ClientError> {
        self.require_producer_watermark_support()?;
        request.validate_persisted().map_err(ProtocolError::from)?;
        let expected_producer_id = request.producer_id.clone();
        let expected_epoch = request.epoch;
        let expected_seq = request.seq;
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::GetProducerStreamResult((&request).into()),
            move |response| {
                let Some(wire::response_envelope::Body::GetProducerStreamResult(reply)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "get_producer_stream_result returned another response type",
                    ));
                };
                let record: Option<ProducerStreamResultRecord> = reply
                    .result
                    .map(TryInto::try_into)
                    .transpose()
                    .map_err(ClientError::from)?;
                if let Some(ref item) = record
                    && (item.producer_id != expected_producer_id
                        || item.epoch != expected_epoch
                        || item.seq != expected_seq)
                {
                    return Err(ClientError::UnexpectedResponse(
                        "get_producer_stream_result identity mismatch",
                    ));
                }
                Ok(record)
            },
        )
        .await
    }

    /// 在流元数据锁下对未生效缺号占位撤销；若已执行则返回原结果。
    /// Explicitly skips an unapplied sequence under stream lock; returns original result if already applied.
    pub async fn skip_producer_stream_seq(
        &self,
        request: SkipProducerStreamSeqRequest,
    ) -> Result<SkipProducerSeqOutcome, ClientError> {
        self.require_producer_watermark_support()?;
        request.validate_persisted().map_err(ProtocolError::from)?;
        let expected_operation_id = tiangz_dbproxy_core::format_producer_operation_id(
            &request.producer_id,
            request.epoch,
            request.seq,
        )
        .map_err(ProtocolError::from)?;
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::SkipProducerStreamSeq((&request).into()),
            move |response| {
                let Some(wire::response_envelope::Body::SkipProducerStreamSeq(reply)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "skip_producer_stream_seq returned another response type",
                    ));
                };
                let outcome: SkipProducerSeqOutcome =
                    reply.try_into().map_err(ClientError::from)?;
                let actual_op_id = match &outcome {
                    SkipProducerSeqOutcome::Skipped { operation_id, .. }
                    | SkipProducerSeqOutcome::AlreadySkipped { operation_id, .. }
                    | SkipProducerSeqOutcome::AlreadyApplied { operation_id, .. } => operation_id,
                };
                if actual_op_id != &expected_operation_id {
                    return Err(ClientError::UnexpectedResponse(
                        "skip_producer_stream_seq operation_id mismatch",
                    ));
                }
                Ok(outcome)
            },
        )
        .await
    }

    /// 核对连续前缀终态可证后以 CAS 推进水位线；相同请求重试返回当前已达水位。
    /// Advances a producer stream watermark via CAS after verifying the contiguous terminal prefix.
    pub async fn advance_producer_watermark(
        &self,
        request: AdvanceProducerWatermarkRequest,
    ) -> Result<ProducerWatermarkAdvanceOutcome, ClientError> {
        self.require_producer_watermark_support()?;
        request.validate_persisted().map_err(ProtocolError::from)?;
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::AdvanceProducerWatermark((&request).into()),
            |response| {
                let Some(wire::response_envelope::Body::AdvanceProducerWatermark(reply)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "advance_producer_watermark returned another response type",
                    ));
                };
                reply.try_into().map_err(ClientError::from)
            },
        )
        .await
    }

    /// 确认 `1..=last_seq` 全部终结后封存当前代次并更新 `sealed_max_epoch`。
    /// Seals the current epoch once `1..=last_seq` are terminal and updates `sealed_max_epoch`.
    pub async fn seal_producer_epoch(
        &self,
        request: SealProducerEpochRequest,
    ) -> Result<ProducerEpochSealOutcome, ClientError> {
        self.require_producer_watermark_support()?;
        request.validate_persisted().map_err(ProtocolError::from)?;
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::SealProducerEpoch((&request).into()),
            |response| {
                let Some(wire::response_envelope::Body::SealProducerEpoch(reply)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "seal_producer_epoch returned another response type",
                    ));
                };
                reply.try_into().map_err(ClientError::from)
            },
        )
        .await
    }

    /// 旋转当前租户的生产者流权威代次（`stream_era`），隔离数据库回退前的旧写入方直至重新打开流。
    /// Rotates the tenant's producer stream authority era to isolate stale writers after DB rollback.
    pub async fn rotate_producer_stream_era(
        &self,
        request: RotateProducerStreamEraRequest,
    ) -> Result<RotateProducerStreamEraOutcome, ClientError> {
        self.require_producer_watermark_support()?;
        request.validate_persisted().map_err(ProtocolError::from)?;
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::RotateProducerStreamEra((&request).into()),
            |response| {
                let Some(wire::response_envelope::Body::RotateProducerStreamEra(reply)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "rotate_producer_stream_era returned another response type",
                    ));
                };
                let outcome: RotateProducerStreamEraOutcome =
                    reply.try_into().map_err(ClientError::from)?;
                if outcome.new_stream_era <= outcome.previous_stream_era {
                    return Err(ClientError::UnexpectedResponse(
                        "rotate_producer_stream_era did not advance stream_era",
                    ));
                }
                Ok(outcome)
            },
        )
        .await
    }

    /// 返回当前已连接的服务端是否协商启用了 `lease_fencing_v1` 能力。
    /// Returns true if the connected server advertised `lease_fencing_v1`.
    pub fn supports_lease_fencing(&self) -> bool {
        self.current().supports_capability(LEASE_FENCING_CAPABILITY)
    }

    fn require_lease_fencing_support(&self) -> Result<(), ClientError> {
        if !self.supports_lease_fencing() {
            return Err(ClientError::Remote(RemoteError {
                code: wire::ErrorCode::UnsupportedCapability,
                message: format!(
                    "DBProxy server does not support capability {LEASE_FENCING_CAPABILITY}"
                ),
                actual_revision: None,
            }));
        }
        Ok(())
    }

    /// 抢占或接管跨机器资源租约（`pending` 态返回单调递增 `epoch`）。
    /// Acquires or takes over a cross-machine resource lease in `pending` state.
    pub async fn acquire_lease(
        &self,
        request: AcquireLeaseRequest,
    ) -> Result<LeaseMutationOutcome, ClientError> {
        self.require_lease_fencing_support()?;
        request.validate().map_err(ProtocolError::from)?;
        let expected_type = request.resource_type.clone();
        let expected_id = request.resource_id.clone();
        let expected_owner = request.owner_instance.clone();
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::AcquireLease((&request).into()),
            move |response| {
                let Some(wire::response_envelope::Body::AcquireLease(reply)) = response.body else {
                    return Err(ClientError::UnexpectedResponse(
                        "acquire_lease returned another response type",
                    ));
                };
                let outcome: LeaseMutationOutcome = reply.try_into().map_err(ClientError::from)?;
                if outcome.lease.resource_type != expected_type
                    || outcome.lease.resource_id != expected_id
                    || outcome.lease.owner_instance != expected_owner
                {
                    return Err(ClientError::UnexpectedResponse(
                        "acquire_lease response identity mismatch",
                    ));
                }
                Ok(outcome)
            },
        )
        .await
    }

    /// 激活未过期的 `pending` 租约为 `active`。
    /// Activates an unexpired `pending` lease into `active`.
    pub async fn activate_lease(
        &self,
        request: ActivateLeaseRequest,
    ) -> Result<LeaseMutationOutcome, ClientError> {
        self.require_lease_fencing_support()?;
        request.validate().map_err(ProtocolError::from)?;
        let expected_type = request.resource_type.clone();
        let expected_id = request.resource_id.clone();
        let expected_era = request.authority_era;
        let expected_epoch = request.epoch;
        let expected_owner = request.owner_instance.clone();
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::ActivateLease((&request).into()),
            move |response| {
                let Some(wire::response_envelope::Body::ActivateLease(reply)) = response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "activate_lease returned another response type",
                    ));
                };
                let outcome: LeaseMutationOutcome = reply.try_into().map_err(ClientError::from)?;
                if outcome.lease.resource_type != expected_type
                    || outcome.lease.resource_id != expected_id
                    || outcome.lease.authority_era != expected_era
                    || outcome.lease.epoch != expected_epoch
                    || outcome.lease.owner_instance != expected_owner
                {
                    return Err(ClientError::UnexpectedResponse(
                        "activate_lease response identity mismatch",
                    ));
                }
                Ok(outcome)
            },
        )
        .await
    }

    /// 续租当前处于 `active` 且未过期的租约。
    /// Renews an active, unexpired resource lease.
    pub async fn renew_lease(
        &self,
        request: RenewLeaseRequest,
    ) -> Result<LeaseMutationOutcome, ClientError> {
        self.require_lease_fencing_support()?;
        request.validate().map_err(ProtocolError::from)?;
        let expected_type = request.resource_type.clone();
        let expected_id = request.resource_id.clone();
        let expected_era = request.authority_era;
        let expected_epoch = request.epoch;
        let expected_owner = request.owner_instance.clone();
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::RenewLease((&request).into()),
            move |response| {
                let Some(wire::response_envelope::Body::RenewLease(reply)) = response.body else {
                    return Err(ClientError::UnexpectedResponse(
                        "renew_lease returned another response type",
                    ));
                };
                let outcome: LeaseMutationOutcome = reply.try_into().map_err(ClientError::from)?;
                if outcome.lease.resource_type != expected_type
                    || outcome.lease.resource_id != expected_id
                    || outcome.lease.authority_era != expected_era
                    || outcome.lease.epoch != expected_epoch
                    || outcome.lease.owner_instance != expected_owner
                {
                    return Err(ClientError::UnexpectedResponse(
                        "renew_lease response identity mismatch",
                    ));
                }
                Ok(outcome)
            },
        )
        .await
    }

    /// 主动释放当前租约（`epoch` 永久保留不归零）。
    /// Releases a `pending` or `active` lease while retaining its monotonic `epoch`.
    pub async fn release_lease(
        &self,
        request: ReleaseLeaseRequest,
    ) -> Result<LeaseMutationOutcome, ClientError> {
        self.require_lease_fencing_support()?;
        request.validate().map_err(ProtocolError::from)?;
        let expected_type = request.resource_type.clone();
        let expected_id = request.resource_id.clone();
        let expected_era = request.authority_era;
        let expected_epoch = request.epoch;
        let expected_owner = request.owner_instance.clone();
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::ReleaseLease((&request).into()),
            move |response| {
                let Some(wire::response_envelope::Body::ReleaseLease(reply)) = response.body else {
                    return Err(ClientError::UnexpectedResponse(
                        "release_lease returned another response type",
                    ));
                };
                let outcome: LeaseMutationOutcome = reply.try_into().map_err(ClientError::from)?;
                if outcome.lease.resource_type != expected_type
                    || outcome.lease.resource_id != expected_id
                    || outcome.lease.authority_era != expected_era
                    || outcome.lease.epoch != expected_epoch
                    || outcome.lease.owner_instance != expected_owner
                {
                    return Err(ClientError::UnexpectedResponse(
                        "release_lease response identity mismatch",
                    ));
                }
                Ok(outcome)
            },
        )
        .await
    }

    /// 只读查询租约记录与权威时钟/可写状态。
    /// Read-only query for a resource lease, authority era, writability, and clock.
    pub async fn get_lease(
        &self,
        request: GetLeaseRequest,
    ) -> Result<GetLeaseOutcome, ClientError> {
        self.require_lease_fencing_support()?;
        request.validate().map_err(ProtocolError::from)?;
        let expected_type = request.resource_type.clone();
        let expected_id = request.resource_id.clone();
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::GetLease((&request).into()),
            move |response| {
                let Some(wire::response_envelope::Body::GetLease(reply)) = response.body else {
                    return Err(ClientError::UnexpectedResponse(
                        "get_lease returned another response type",
                    ));
                };
                let outcome: GetLeaseOutcome = reply.try_into().map_err(ClientError::from)?;
                if let Some(ref lease) = outcome.lease
                    && (lease.resource_type != expected_type || lease.resource_id != expected_id)
                {
                    return Err(ClientError::UnexpectedResponse(
                        "get_lease response identity mismatch",
                    ));
                }
                Ok(outcome)
            },
        )
        .await
    }

    /// 备份恢复或权威重建后旋转租户 `authority_era`，使全部旧代次凭证立即失效。
    /// Rotates tenant `authority_era` after backup restore, invalidating all prior credentials.
    pub async fn rotate_lease_authority_era(
        &self,
        request: RotateLeaseAuthorityEraRequest,
    ) -> Result<RotateLeaseAuthorityEraOutcome, ClientError> {
        self.require_lease_fencing_support()?;
        request.validate().map_err(ProtocolError::from)?;
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::RotateLeaseAuthorityEra((&request).into()),
            |response| {
                let Some(wire::response_envelope::Body::RotateLeaseAuthorityEra(reply)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "rotate_lease_authority_era returned another response type",
                    ));
                };
                let outcome: RotateLeaseAuthorityEraOutcome =
                    reply.try_into().map_err(ClientError::from)?;
                if outcome.new_authority_era <= outcome.previous_authority_era {
                    return Err(ClientError::UnexpectedResponse(
                        "rotate_lease_authority_era did not advance authority_era",
                    ));
                }
                Ok(outcome)
            },
        )
        .await
    }

    pub async fn apply_multi_transaction(
        &self,
        request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWriteOutcome, ClientError> {
        self.apply_records(request, None, &[]).await
    }

    /// 携带可选租约凭证执行多记录事务写入。
    /// Applies a multi-record transactional write with optional same-transaction `LeaseFenceToken` enforcement.
    pub async fn apply_multi_transaction_with_lease_fences(
        &self,
        request: MultiRecordTransactionalWrite,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, ClientError> {
        self.apply_records(request, None, lease_fences).await
    }

    pub async fn commit_records(
        &self,
        request: MultiRecordTransactionalWrite,
        effects: tiangz_dbproxy_core::CommitEffects,
    ) -> Result<MultiRecordTransactionalWriteOutcome, ClientError> {
        self.apply_records(request, Some(effects), &[]).await
    }

    /// 携带可选租约凭证原子提交多记录事务与通用效果。
    /// Commits multi-record writes and effects with optional same-transaction `LeaseFenceToken` enforcement.
    pub async fn commit_records_with_lease_fences(
        &self,
        request: MultiRecordTransactionalWrite,
        effects: tiangz_dbproxy_core::CommitEffects,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, ClientError> {
        self.apply_records(request, Some(effects), lease_fences)
            .await
    }

    async fn apply_records(
        &self,
        request: MultiRecordTransactionalWrite,
        effects: Option<tiangz_dbproxy_core::CommitEffects>,
        lease_fences: &[LeaseFenceToken],
    ) -> Result<MultiRecordTransactionalWriteOutcome, ClientError> {
        let wire_fences = if lease_fences.is_empty() {
            Vec::new()
        } else {
            self.require_lease_fencing_support()?;
            let normalized = normalize_lease_fences(lease_fences).map_err(ProtocolError::from)?;
            to_wire_lease_fences(&normalized)
        };
        let budget = RequestBudget::new(self.config.request_timeout)?;
        if request.writes.is_empty() || request.writes.len() > MAX_TRANSACTION_RECORDS {
            return Err(ClientError::InvalidConfig(
                "multi-record transaction size is outside the protocol limit",
            ));
        }
        let expected_revisions = request
            .writes
            .iter()
            .map(|write| {
                let next = write
                    .expected_revision
                    .0
                    .checked_add(1)
                    .ok_or(ClientError::InvalidConfig("expected revision overflow"))?;
                Ok((write.record.clone(), Revision(next)))
            })
            .collect::<Result<HashMap<_, _>, ClientError>>()?;
        if expected_revisions.len() != request.writes.len() {
            return Err(ClientError::InvalidConfig(
                "multi-record transaction writes contain duplicate records",
            ));
        }
        let is_commit = effects.is_some();
        let body = if let Some(effects) = effects {
            if effects.appends.len() > MAX_TRANSACTION_RECORDS
                || effects.outbox_events.len() > tiangz_dbproxy_protocol::MAX_OUTBOX_EVENTS
            {
                return Err(ClientError::InvalidConfig("commit effects exceed limits"));
            }
            wire::request_envelope::Body::CommitRecords(wire::CommitRecordsRequest {
                operation_id: request.operation_id,
                writes: request.writes.iter().map(Into::into).collect(),
                result: request.result,
                appends: effects.appends.iter().map(Into::into).collect(),
                outbox_events: effects.outbox_events.iter().map(Into::into).collect(),
                lease_fences: wire_fences,
            })
        } else {
            wire::request_envelope::Body::ApplyMultiTransaction(
                wire::ApplyMultiTransactionRequest {
                    operation_id: request.operation_id,
                    writes: request.writes.iter().map(Into::into).collect(),
                    result: request.result,
                    lease_fences: wire_fences,
                },
            )
        };
        self.call_parsed(budget, body, |response| {
            let result = match response.body {
                Some(wire::response_envelope::Body::ApplyMultiTransaction(r)) if !is_commit => r,
                Some(wire::response_envelope::Body::CommitRecords(r)) if is_commit => r,
                _ => {
                    return Err(ClientError::UnexpectedResponse(
                        "record commit returned another response type",
                    ));
                }
            };
            let records = result
                .records
                .into_iter()
                .map(|receipt| {
                    let record = receipt
                        .record
                        .ok_or(ClientError::UnexpectedResponse(
                            "multi-transaction receipt is missing its record",
                        ))?
                        .try_into()?;
                    Ok(TransactionRecordReceipt {
                        record,
                        new_revision: Revision(receipt.new_revision),
                    })
                })
                .collect::<Result<Vec<_>, ClientError>>()?;
            if records.len() != expected_revisions.len()
                || records
                    .iter()
                    .map(|r| &r.record)
                    .collect::<HashSet<_>>()
                    .len()
                    != records.len()
                || records
                    .iter()
                    .any(|r| expected_revisions.get(&r.record) != Some(&r.new_revision))
            {
                return Err(ClientError::UnexpectedResponse(
                    "multi-transaction receipt does not match requested records",
                ));
            }
            let disposition =
                wire::WriteDisposition::try_from(result.disposition).map_err(|_| {
                    ClientError::UnexpectedResponse("multi-transaction disposition is invalid")
                })?;
            match disposition {
                wire::WriteDisposition::Applied => {
                    Ok(MultiRecordTransactionalWriteOutcome::Applied {
                        records,
                        result: result.result,
                    })
                }
                wire::WriteDisposition::Duplicate => {
                    Ok(MultiRecordTransactionalWriteOutcome::Duplicate {
                        records,
                        result: result.result,
                    })
                }
                _ => Err(ClientError::UnexpectedResponse(
                    "multi-transaction returned an invalid disposition",
                )),
            }
        })
        .await
    }

    pub async fn load_multi_transaction(
        &self,
        operation_id: &str,
        records: &[RecordKey],
    ) -> Result<Option<MultiRecordTransactionReceipt>, ClientError> {
        let budget = RequestBudget::new(self.config.request_timeout)?;
        if operation_id.trim().is_empty()
            || records.is_empty()
            || records.len() > MAX_TRANSACTION_RECORDS
        {
            return Err(ClientError::InvalidConfig(
                "multi-transaction lookup arguments are invalid",
            ));
        }
        self.call_parsed(
            budget,
            wire::request_envelope::Body::LoadMultiTransaction(wire::LoadMultiTransactionRequest {
                operation_id: operation_id.to_string(),
                records: records.iter().map(Into::into).collect(),
            }),
            |response| {
                let Some(wire::response_envelope::Body::LoadMultiTransaction(result)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "multi-transaction lookup returned another response type",
                    ));
                };
                let Some(receipt) = result.receipt else {
                    return Ok(None);
                };
                if receipt.operation_id != operation_id {
                    return Err(ClientError::UnexpectedResponse(
                        "multi-transaction receipt identity mismatch",
                    ));
                }
                let receipts = receipt
                    .records
                    .into_iter()
                    .map(|item| {
                        Ok(TransactionRecordReceipt {
                            record: item
                                .record
                                .ok_or(ClientError::UnexpectedResponse(
                                    "multi-transaction lookup record is missing",
                                ))?
                                .try_into()?,
                            new_revision: Revision(item.new_revision),
                        })
                    })
                    .collect::<Result<Vec<_>, ClientError>>()?;
                let expected_set: HashSet<&RecordKey> = records.iter().collect();
                if receipts.len() != expected_set.len()
                    || receipts
                        .iter()
                        .map(|r| &r.record)
                        .collect::<HashSet<_>>()
                        .len()
                        != receipts.len()
                    || receipts.iter().any(|r| {
                        !expected_set.contains(&r.record) || r.new_revision == Revision::ZERO
                    })
                {
                    return Err(ClientError::UnexpectedResponse(
                        "multi-transaction lookup receipt does not match requested records",
                    ));
                }
                Ok(Some(MultiRecordTransactionReceipt {
                    operation_id: receipt.operation_id,
                    records: receipts,
                    result: receipt.result,
                }))
            },
        )
        .await
    }

    pub async fn load_trade(&self, trade_id: &str) -> Result<Option<TradeEnvelope>, ClientError> {
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::LoadTrade(wire::LoadTradeRequest {
                trade_id: trade_id.to_string(),
            }),
            |response| {
                let Some(wire::response_envelope::Body::LoadTrade(result)) = response.body else {
                    return Err(ClientError::UnexpectedResponse(
                        "trade lookup returned another response type",
                    ));
                };
                let trade: Option<TradeEnvelope> = result
                    .trade
                    .map(TryInto::try_into)
                    .transpose()
                    .map_err(ClientError::from)?;
                if trade
                    .as_ref()
                    .is_some_and(|trade| trade.trade_id != trade_id)
                {
                    return Err(ClientError::UnexpectedResponse(
                        "trade lookup identity mismatch",
                    ));
                }
                Ok(trade)
            },
        )
        .await
    }

    pub async fn apply_trade_transaction(
        &self,
        request: TradeTransaction,
    ) -> Result<TradeTransactionOutcome, ClientError> {
        let budget = RequestBudget::new(self.config.request_timeout)?;
        let operation_id = request.operation_id.clone();
        let trade_id = request.transition.trade_id.clone();
        self.call_parsed(
            budget,
            wire::request_envelope::Body::ApplyTradeTransaction((&request).into()),
            |response| {
                let Some(wire::response_envelope::Body::ApplyTradeTransaction(result)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "trade transaction returned another response type",
                    ));
                };
                let receipt: TradeReceipt = result
                    .receipt
                    .ok_or(ClientError::UnexpectedResponse(
                        "trade transaction response is missing its receipt",
                    ))?
                    .try_into()?;
                if receipt.operation_id != operation_id
                    || receipt.trade_id != trade_id
                    || !trade_receipt_matches_request(&receipt, &request)
                {
                    return Err(ClientError::UnexpectedResponse(
                        "trade transaction receipt does not match the request",
                    ));
                }
                match wire::WriteDisposition::try_from(result.disposition).ok() {
                    Some(wire::WriteDisposition::Applied) => {
                        Ok(TradeTransactionOutcome::Applied(receipt))
                    }
                    Some(wire::WriteDisposition::Duplicate) => {
                        Ok(TradeTransactionOutcome::Duplicate(receipt))
                    }
                    _ => Err(ClientError::UnexpectedResponse(
                        "trade transaction returned an invalid disposition",
                    )),
                }
            },
        )
        .await
    }

    pub async fn load_trade_transaction(
        &self,
        operation_id: &str,
        trade_id: &str,
    ) -> Result<Option<TradeReceipt>, ClientError> {
        let budget = RequestBudget::new(self.config.request_timeout)?;
        self.call_parsed(
            budget,
            wire::request_envelope::Body::LoadTradeTransaction(wire::LoadTradeTransactionRequest {
                operation_id: operation_id.to_string(),
                trade_id: trade_id.to_string(),
            }),
            |response| {
                let Some(wire::response_envelope::Body::LoadTradeTransaction(result)) =
                    response.body
                else {
                    return Err(ClientError::UnexpectedResponse(
                        "trade transaction lookup returned another response type",
                    ));
                };
                let receipt = result
                    .receipt
                    .map(TryInto::try_into)
                    .transpose()
                    .map_err(ClientError::from)?;
                if receipt.as_ref().is_some_and(|receipt: &TradeReceipt| {
                    receipt.operation_id != operation_id || receipt.trade_id != trade_id
                }) {
                    return Err(ClientError::UnexpectedResponse(
                        "trade transaction lookup identity mismatch",
                    ));
                }
                Ok(receipt)
            },
        )
        .await
    }
}

fn trade_receipt_matches_request(receipt: &TradeReceipt, request: &TradeTransaction) -> bool {
    let Some(expected_trade_version) = request.transition.expected_version.0.checked_add(1) else {
        return false;
    };
    if receipt.new_trade_version != Revision(expected_trade_version)
        || receipt.state != request.transition.next_state
        || receipt.result != request.result
    {
        return false;
    }

    let mut expected_records = request
        .writes
        .iter()
        .filter_map(|write| {
            write
                .expected_revision
                .0
                .checked_add(1)
                .map(|revision| (&write.record, Revision(revision)))
        })
        .collect::<Vec<_>>();
    if expected_records.len() != request.writes.len() {
        return false;
    }
    expected_records.sort_by(|left, right| {
        left.0
            .namespace
            .cmp(&right.0.namespace)
            .then_with(|| left.0.key.cmp(&right.0.key))
    });
    let mut actual_records = receipt.records.iter().collect::<Vec<_>>();
    actual_records.sort_by(|left, right| {
        left.record
            .namespace
            .cmp(&right.record.namespace)
            .then_with(|| left.record.key.cmp(&right.record.key))
    });
    if expected_records.len() != actual_records.len()
        || expected_records.iter().zip(actual_records).any(
            |((expected_record, expected_revision), actual)| {
                *expected_record != &actual.record || *expected_revision != actual.new_revision
            },
        )
    {
        return false;
    }

    let mut expected_postings = request
        .ledger_postings
        .iter()
        .map(|posting| posting.posting_id.as_str())
        .collect::<Vec<_>>();
    expected_postings.sort_unstable();
    let mut actual_postings = receipt
        .ledger_posting_ids
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    actual_postings.sort_unstable();
    let mut expected_events = request
        .outbox_events
        .iter()
        .map(|event| event.event_id.as_str())
        .collect::<Vec<_>>();
    expected_events.sort_unstable();
    let mut actual_events = receipt
        .outbox_event_ids
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    actual_events.sort_unstable();
    expected_postings == actual_postings && expected_events == actual_events
}

#[async_trait]
impl AsyncSnapshotStore for DbProxyClient {
    type Error = ClientError;

    async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, Self::Error> {
        DbProxyClient::load(self, record).await
    }

    async fn save(&mut self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, Self::Error> {
        DbProxyClient::save(self, request).await
    }
}

#[async_trait]
impl AsyncTransactionalStore for DbProxyClient {
    type Error = ClientError;

    async fn load_receipt(
        &self,
        operation_id: &str,
        record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, Self::Error> {
        self.load_transaction(operation_id, record).await
    }

    async fn apply(
        &mut self,
        request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, Self::Error> {
        self.apply_transaction(request).await
    }
}

#[async_trait]
impl AsyncMultiRecordTransactionStore for DbProxyClient {
    type Error = ClientError;

    async fn load_multi_receipt(
        &self,
        operation_id: &str,
        records: &[RecordKey],
    ) -> Result<Option<MultiRecordTransactionReceipt>, Self::Error> {
        self.load_multi_transaction(operation_id, records).await
    }

    async fn apply_multi(
        &mut self,
        request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWriteOutcome, Self::Error> {
        self.apply_multi_transaction(request).await
    }
}

#[async_trait]
impl AsyncTradeStore for DbProxyClient {
    type Error = ClientError;

    async fn load_trade(&self, trade_id: &str) -> Result<Option<TradeEnvelope>, Self::Error> {
        DbProxyClient::load_trade(self, trade_id).await
    }

    async fn load_trade_receipt(
        &self,
        operation_id: &str,
        trade_id: &str,
    ) -> Result<Option<TradeReceipt>, Self::Error> {
        self.load_trade_transaction(operation_id, trade_id).await
    }

    async fn apply_trade(
        &mut self,
        request: TradeTransaction,
    ) -> Result<TradeTransactionOutcome, Self::Error> {
        self.apply_trade_transaction(request).await
    }
}

#[async_trait]
impl AsyncSnapshotStore for DbProxyClientPool {
    type Error = ClientError;

    async fn load(&self, record: &RecordKey) -> Result<Option<SnapshotEnvelope>, Self::Error> {
        DbProxyClientPool::load(self, record).await
    }

    async fn save(&mut self, request: SnapshotWrite) -> Result<SnapshotWriteOutcome, Self::Error> {
        DbProxyClientPool::save(self, request).await
    }
}

#[async_trait]
impl AsyncTransactionalStore for DbProxyClientPool {
    type Error = ClientError;

    async fn load_receipt(
        &self,
        operation_id: &str,
        record: &RecordKey,
    ) -> Result<Option<TransactionReceipt>, Self::Error> {
        self.load_transaction(operation_id, record).await
    }

    async fn apply(
        &mut self,
        request: TransactionalWrite,
    ) -> Result<TransactionalWriteOutcome, Self::Error> {
        self.apply_transaction(request).await
    }
}

#[async_trait]
impl AsyncMultiRecordTransactionStore for DbProxyClientPool {
    type Error = ClientError;

    async fn load_multi_receipt(
        &self,
        operation_id: &str,
        records: &[RecordKey],
    ) -> Result<Option<MultiRecordTransactionReceipt>, Self::Error> {
        self.load_multi_transaction(operation_id, records).await
    }

    async fn apply_multi(
        &mut self,
        request: MultiRecordTransactionalWrite,
    ) -> Result<MultiRecordTransactionalWriteOutcome, Self::Error> {
        self.apply_multi_transaction(request).await
    }
}

#[async_trait]
impl AsyncTradeStore for DbProxyClientPool {
    type Error = ClientError;

    async fn load_trade(&self, trade_id: &str) -> Result<Option<TradeEnvelope>, Self::Error> {
        DbProxyClientPool::load_trade(self, trade_id).await
    }

    async fn load_trade_receipt(
        &self,
        operation_id: &str,
        trade_id: &str,
    ) -> Result<Option<TradeReceipt>, Self::Error> {
        self.load_trade_transaction(operation_id, trade_id).await
    }

    async fn apply_trade(
        &mut self,
        request: TradeTransaction,
    ) -> Result<TradeTransactionOutcome, Self::Error> {
        self.apply_trade_transaction(request).await
    }
}

fn remote_error(error: Option<wire::RpcError>) -> RemoteError {
    let error = error.unwrap_or_else(|| wire::RpcError {
        code: wire::ErrorCode::Internal.into(),
        message: "server rejected the request without an error payload".to_string(),
        actual_revision: None,
    });
    RemoteError {
        code: wire::ErrorCode::try_from(error.code).unwrap_or(wire::ErrorCode::Internal),
        message: error.message,
        actual_revision: error.actual_revision.map(Revision),
    }
}

fn snapshot_write_outcome(
    result: wire::SaveSnapshotResponse,
    expected_revision: Option<Revision>,
) -> Result<SnapshotWriteOutcome, ClientError> {
    let disposition = match wire::WriteDisposition::try_from(result.disposition).ok() {
        Some(wire::WriteDisposition::Applied) => wire::WriteDisposition::Applied,
        Some(wire::WriteDisposition::Duplicate) => wire::WriteDisposition::Duplicate,
        _ => {
            return Err(ClientError::UnexpectedResponse(
                "save returned an invalid disposition",
            ));
        }
    };
    let revision = Revision(result.revision);
    if revision == Revision::ZERO {
        return Err(ClientError::UnexpectedResponse(
            "save returned a zero revision",
        ));
    }
    if let Some(expected) = expected_revision {
        let next =
            expected
                .0
                .checked_add(1)
                .map(Revision)
                .ok_or(ClientError::UnexpectedResponse(
                    "save expected revision overflow",
                ))?;
        if revision != next {
            return Err(ClientError::UnexpectedResponse(
                "save returned an unexpected revision",
            ));
        }
    }
    match disposition {
        wire::WriteDisposition::Applied => Ok(SnapshotWriteOutcome::Applied { revision }),
        wire::WriteDisposition::Duplicate => Ok(SnapshotWriteOutcome::Duplicate { revision }),
        _ => unreachable!(),
    }
}

fn validate_snapshot_write_batch(requests: &[SnapshotWrite]) -> Result<(), ClientError> {
    if requests.is_empty() || requests.len() > MAX_BATCH_SNAPSHOT_WRITES {
        return Err(ClientError::InvalidConfig(
            "batch snapshot write size is outside the protocol limit",
        ));
    }
    if requests
        .iter()
        .map(|request| &request.record)
        .collect::<HashSet<_>>()
        .len()
        != requests.len()
    {
        return Err(ClientError::InvalidConfig(
            "batch snapshot writes contain duplicate records",
        ));
    }
    if requests
        .iter()
        .map(|request| request.request_id.as_str())
        .collect::<HashSet<_>>()
        .len()
        != requests.len()
    {
        return Err(ClientError::InvalidConfig(
            "batch snapshot writes contain duplicate request ids",
        ));
    }
    Ok(())
}

fn is_reconnectable(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::RequestTimeout
            | ClientError::ConnectionUnusable
            | ClientError::ConnectionClosed
            | ClientError::Protocol(ProtocolError::Io(_))
    )
}

fn is_endpoint_unavailable(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::ConnectTimeout
            | ClientError::ConnectionClosed
            | ClientError::Protocol(ProtocolError::Io(_))
    )
}

// Only candidate connection loops use this rule. Business Remote errors never trigger it,
// local InvalidConfig errors fail immediately, and observations remain Rejected.
fn is_candidate_handshake_rejection(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::Remote(RemoteError {
            code: wire::ErrorCode::Unauthorized
                | wire::ErrorCode::ProtocolMismatch
                | wire::ErrorCode::UnsupportedCapability,
            ..
        }) | ClientError::UnexpectedResponse(_)
    )
}

fn is_mutating_request(body: &wire::request_envelope::Body) -> bool {
    match body {
        wire::request_envelope::Body::LoadSnapshot(_)
        | wire::request_envelope::Body::LoadMultiSnapshot(_)
        | wire::request_envelope::Body::LoadTransaction(_)
        | wire::request_envelope::Body::LoadMultiTransaction(_)
        | wire::request_envelope::Body::LoadTrade(_)
        | wire::request_envelope::Body::LoadTradeTransaction(_)
        | wire::request_envelope::Body::GetProducerStreamResult(_)
        | wire::request_envelope::Body::GetLease(_) => false,
        wire::request_envelope::Body::SaveSnapshot(_)
        | wire::request_envelope::Body::SaveMultiSnapshot(_)
        | wire::request_envelope::Body::EnqueueSnapshot(_)
        | wire::request_envelope::Body::EnqueueMultiSnapshot(_)
        | wire::request_envelope::Body::ApplyTransaction(_)
        | wire::request_envelope::Body::ApplyMultiTransaction(_)
        | wire::request_envelope::Body::ApplyTradeTransaction(_)
        | wire::request_envelope::Body::CommitRecords(_)
        | wire::request_envelope::Body::OpenProducerStream(_)
        | wire::request_envelope::Body::WriteProducerMultiTransaction(_)
        | wire::request_envelope::Body::SkipProducerStreamSeq(_)
        | wire::request_envelope::Body::AdvanceProducerWatermark(_)
        | wire::request_envelope::Body::SealProducerEpoch(_)
        | wire::request_envelope::Body::RotateProducerStreamEra(_)
        | wire::request_envelope::Body::AcquireLease(_)
        | wire::request_envelope::Body::ActivateLease(_)
        | wire::request_envelope::Body::RenewLease(_)
        | wire::request_envelope::Body::ReleaseLease(_)
        | wire::request_envelope::Body::RotateLeaseAuthorityEra(_) => true,
    }
}

fn request_operation(body: &wire::request_envelope::Body) -> &'static str {
    match body {
        wire::request_envelope::Body::LoadSnapshot(_) => "load_snapshot",
        wire::request_envelope::Body::LoadMultiSnapshot(_) => "load_multi_snapshot",
        wire::request_envelope::Body::SaveSnapshot(_) => "save_snapshot",
        wire::request_envelope::Body::SaveMultiSnapshot(_) => "save_multi_snapshot",
        wire::request_envelope::Body::EnqueueSnapshot(_) => "enqueue_snapshot",
        wire::request_envelope::Body::EnqueueMultiSnapshot(_) => "enqueue_multi_snapshot",
        wire::request_envelope::Body::ApplyTransaction(_) => "apply_transaction",
        wire::request_envelope::Body::LoadTransaction(_) => "load_transaction",
        wire::request_envelope::Body::ApplyMultiTransaction(_) => "apply_multi_transaction",
        wire::request_envelope::Body::LoadMultiTransaction(_) => "load_multi_transaction",
        wire::request_envelope::Body::ApplyTradeTransaction(_) => "apply_trade_transaction",
        wire::request_envelope::Body::LoadTrade(_) => "load_trade",
        wire::request_envelope::Body::LoadTradeTransaction(_) => "load_trade_transaction",
        wire::request_envelope::Body::CommitRecords(_) => "commit_records",
        wire::request_envelope::Body::OpenProducerStream(_) => "open_producer_stream",
        wire::request_envelope::Body::WriteProducerMultiTransaction(_) => {
            "write_producer_multi_transaction"
        }
        wire::request_envelope::Body::GetProducerStreamResult(_) => "get_producer_stream_result",
        wire::request_envelope::Body::SkipProducerStreamSeq(_) => "skip_producer_stream_seq",
        wire::request_envelope::Body::AdvanceProducerWatermark(_) => "advance_producer_watermark",
        wire::request_envelope::Body::SealProducerEpoch(_) => "seal_producer_epoch",
        wire::request_envelope::Body::RotateProducerStreamEra(_) => "rotate_producer_stream_era",
        wire::request_envelope::Body::AcquireLease(_) => "acquire_lease",
        wire::request_envelope::Body::ActivateLease(_) => "activate_lease",
        wire::request_envelope::Body::RenewLease(_) => "renew_lease",
        wire::request_envelope::Body::ReleaseLease(_) => "release_lease",
        wire::request_envelope::Body::GetLease(_) => "get_lease",
        wire::request_envelope::Body::RotateLeaseAuthorityEra(_) => "rotate_lease_authority_era",
    }
}

fn connection_outcome<T>(result: &Result<T, ClientError>) -> ClientConnectionOutcome {
    match result {
        Ok(_) => ClientConnectionOutcome::Connected,
        Err(ClientError::ConnectTimeout) => ClientConnectionOutcome::Timeout,
        Err(error) if is_endpoint_unavailable(error) => ClientConnectionOutcome::Unavailable,
        Err(_) => ClientConnectionOutcome::Rejected,
    }
}

fn request_outcome(result: &Result<wire::ResponseEnvelope, ClientError>) -> ClientRequestOutcome {
    match result {
        Ok(_) => ClientRequestOutcome::Success,
        Err(ClientError::RequestTimeout | ClientError::RequestNotSentTimeout) => {
            ClientRequestOutcome::Timeout
        }
        Err(ClientError::ConnectionUnusable | ClientError::ConnectionClosed) => {
            ClientRequestOutcome::Unavailable
        }
        Err(ClientError::Protocol(ProtocolError::Io(_))) => ClientRequestOutcome::Unavailable,
        Err(ClientError::Remote(_)) => ClientRequestOutcome::RemoteError,
        Err(_) => ClientRequestOutcome::ProtocolError,
    }
}

struct StableHasher(u64);

impl Default for StableHasher {
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl Hasher for StableHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

#[cfg(test)]
mod reconnect_tests;

#[cfg(test)]
mod timing_tests;

#[cfg(test)]
mod multiplex_tests;

#[cfg(test)]
mod budget_tests;

#[cfg(test)]
mod write_budget_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_config_debug_redacts_the_auth_token() {
        let token = "secret-client-token";
        let debug = format!("{:?}", ClientConfig::new("127.0.0.1:7800", token, "test"));
        assert!(!debug.contains(token));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn only_transport_failures_are_classified_as_unavailable() {
        assert!(is_endpoint_unavailable(&ClientError::ConnectTimeout));
        assert!(is_endpoint_unavailable(&ClientError::ConnectionClosed));
        assert!(!is_endpoint_unavailable(&ClientError::Remote(
            RemoteError {
                code: wire::ErrorCode::Unauthorized,
                message: "bad token".to_string(),
                actual_revision: None,
            }
        )));
        assert!(!is_endpoint_unavailable(&ClientError::InvalidConfig(
            "bad endpoint"
        )));
    }

    #[test]
    fn endpoint_candidates_keep_primary_order_and_remove_duplicates() {
        let config =
            ClientConfig::new("127.0.0.1:7800", "secret-client-token", "test").with_endpoints(
                vec!["127.0.0.1:7800".to_string(), "127.0.0.1:7801".to_string()],
            );
        assert_eq!(
            config.endpoint_candidates().unwrap(),
            vec!["127.0.0.1:7800", "127.0.0.1:7801"]
        );
    }

    #[test]
    fn trade_receipt_must_match_the_submitted_transaction() {
        let record = RecordKey::new("wallet", "buyer").unwrap();
        let request = TradeTransaction {
            operation_id: "trade-op".to_string(),
            transition: tiangz_dbproxy_core::TradeTransition {
                trade_id: "trade-1".to_string(),
                expected_version: Revision::ZERO,
                expected_state: None,
                next_state: tiangz_dbproxy_core::TradeState::Escrowed,
                payload: Vec::new(),
                updated_at_unix_ms: 1,
            },
            writes: vec![tiangz_dbproxy_core::TransactionalRecordWrite {
                record: record.clone(),
                schema: "wallet.snapshot".to_string(),
                schema_version: 1,
                expected_revision: Revision::ZERO,
                payload: Vec::new(),
                updated_at_unix_ms: 1,
            }],
            ledger_postings: Vec::new(),
            outbox_events: Vec::new(),
            result: b"committed".to_vec(),
        };
        let receipt = TradeReceipt {
            operation_id: request.operation_id.clone(),
            trade_id: request.transition.trade_id.clone(),
            new_trade_version: Revision(1),
            state: tiangz_dbproxy_core::TradeState::Escrowed,
            records: vec![TransactionRecordReceipt {
                record,
                new_revision: Revision(1),
            }],
            ledger_posting_ids: Vec::new(),
            outbox_event_ids: Vec::new(),
            result: b"committed".to_vec(),
        };
        assert!(trade_receipt_matches_request(&receipt, &request));

        let mut tampered = receipt;
        tampered.records[0].new_revision = Revision(2);
        assert!(!trade_receipt_matches_request(&tampered, &request));
    }

    #[tokio::test]
    async fn split_pool_rejects_zero_sized_connection_classes_before_connecting() {
        let config = ClientConfig::new(
            "127.0.0.1:1",
            "secret-client-token",
            "split-pool-validation",
        );
        assert!(matches!(
            DbProxyClientPool::connect_split(config.clone(), 0, 1).await,
            Err(ClientError::InvalidConfig("read pool size is zero"))
        ));
        assert!(matches!(
            DbProxyClientPool::connect_split(config, 1, 0).await,
            Err(ClientError::InvalidConfig("write pool size is zero"))
        ));
    }

    #[test]
    fn snapshot_write_outcome_validates_disposition_zero_and_expected_revision() {
        assert_eq!(
            snapshot_write_outcome(
                wire::SaveSnapshotResponse {
                    disposition: wire::WriteDisposition::Applied as i32,
                    revision: 3,
                },
                Some(Revision(2)),
            )
            .unwrap(),
            SnapshotWriteOutcome::Applied {
                revision: Revision(3),
            }
        );
        assert_eq!(
            snapshot_write_outcome(
                wire::SaveSnapshotResponse {
                    disposition: wire::WriteDisposition::Duplicate as i32,
                    revision: 7,
                },
                None,
            )
            .unwrap(),
            SnapshotWriteOutcome::Duplicate {
                revision: Revision(7),
            }
        );
        assert!(matches!(
            snapshot_write_outcome(
                wire::SaveSnapshotResponse {
                    disposition: wire::WriteDisposition::Unspecified as i32,
                    revision: 1,
                },
                Some(Revision::ZERO),
            ),
            Err(ClientError::UnexpectedResponse(
                "save returned an invalid disposition"
            ))
        ));
        assert!(matches!(
            snapshot_write_outcome(
                wire::SaveSnapshotResponse {
                    disposition: wire::WriteDisposition::Applied as i32,
                    revision: 0,
                },
                None,
            ),
            Err(ClientError::UnexpectedResponse(
                "save returned a zero revision"
            ))
        ));
        assert!(matches!(
            snapshot_write_outcome(
                wire::SaveSnapshotResponse {
                    disposition: wire::WriteDisposition::Applied as i32,
                    revision: 4,
                },
                Some(Revision(2)),
            ),
            Err(ClientError::UnexpectedResponse(
                "save returned an unexpected revision"
            ))
        ));
        assert!(matches!(
            snapshot_write_outcome(
                wire::SaveSnapshotResponse {
                    disposition: wire::WriteDisposition::Applied as i32,
                    revision: u64::MAX,
                },
                Some(Revision(u64::MAX)),
            ),
            Err(ClientError::UnexpectedResponse(
                "save expected revision overflow"
            ))
        ));
    }
}
