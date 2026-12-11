# DBProxy 网络协议 v2

## 边界

多租户启动模式 --tenants 不改变线协议：凭据在服务端绑定租户后端，client_name 不参与授权，连接内不得切换。原 --config 仍是单租户。隔离及部署约束见 [多租户说明](multitenancy.md)。

TiangZ 只依赖版本化协议和 SDK，不依赖 Redis、PostgreSQL 或 storage crate。DBProxy 识别通用 RecordKey、Schema、Payload、Revision，以及交易状态/Posting/Outbox 持久化原语，不解释 Scene、Entity、道具或价格。

网络失败不会改变幂等规则：重试必须携带原 `request_id` 或 `operation_id` 和完全相同的请求内容。SDK/Transport 禁止在重连或 Endpoint 切换时替换 ID。

PostgreSQL 普通快照 `request_id` 回执至少保留配置的时长（`storage.receiptRetentionHours`，默认 24 小时，下限 1 小时），后台之后分批清理。回执删除后不再保证返回旧结果：带版本检查的请求仍检查版本，无版本检查的请求可能再次执行。事务 `operation_id` 回执不参与这次清理。详见[回执保留规则](record-deletion-and-receipt-retention.md)。

多记录事务回执（`ApplyMultiTransaction` / 不带效果的 `CommitRecords`）保留 `storage.operationReceiptRetentionDays`（默认 30 天，1–3650）。之后删除事务头和回执记录，操作号只留“已退休”标记；再查询或原样重提这个操作号，返回 `OPERATION_EXPIRED`（2007），**不会返回“查无回执”，也不会重新执行**。标记再保留 `storage.retiredOperationRetentionDays`（默认 7 天，1–3650）后删除，此后这个操作号与从没用过一样：查询返回“没有回执”，提交按新操作处理（期望版本号仍会拒绝记录已变化的提交）。带追加记录或 Outbox 事件的操作不退休。单记录事务和交易回执不受影响。详见[回执保留规则](record-deletion-and-receipt-retention.md)附录二。

## 帧、大小与握手

```text
[4-byte big-endian protobuf length][protobuf payload]
```

- 默认 frame 上限：8 MiB，在按声明长度分配内存前检查；
- 默认单个应用 Payload/Result 上限：1 MiB，可由 `server.maxPayloadBytes` 下调；
- 批量普通快照最多 64 条，多记录/交易快照最多 256 条；
- 交易 Posting 最多 512 条，Outbox 事件最多 64 条；
- 所有 ID、Schema、topic 等文本都有 UTF-8 字节上限，topic 仅允许字母、数字、`.`、`_`、`-`。

第一帧必须是 `ClientHello(protocol_version, protocol_fingerprint, auth_token, client_name, capabilities, required_capabilities)`。当前握手版本是 `2`，fingerprint 是权威 `dbproxy.proto` 先统一为 LF 后的 SHA-256。服务端精确接受当前指纹及以下八个已知向后兼容旧指纹，并向连接回显客户端原值；具体清单与常量以 [dbproxy-protocol/src/lib.rs](../crates/dbproxy-protocol/src/lib.rs) 为准：

- `PRE_PRODUCER_STREAM_ERA_PROTOCOL_FINGERPRINT_V2`
- `PRE_LEASE_FENCING_PROTOCOL_FINGERPRINT_V2`
- `PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2`
- `PRE_OPERATION_EXPIRED_PROTOCOL_FINGERPRINT_V2`
- `LEGACY_PROTOCOL_FINGERPRINT_V2`
- `PRE_COMMIT_PROTOCOL_FINGERPRINT_V2`
- `PRE_RELAY_PROTOCOL_FINGERPRINT_V2`
- `PRE_AUTHORITATIVE_PROTOCOL_FINGERPRINT_V2`

未列出的指纹或不匹配的版本不进入 RPC 调度。proto 的 package 名保留 `tiangz.dbproxy.v1` 只是生成代码命名空间；兼容性由握手版本、指纹和能力协商共同决定。

### 能力协商与存储耐久性绑定

- `ClientHello.capabilities` 声明客户端了解的可选能力，`ClientHello.required_capabilities` 声明客户端强制要求服务端具备的能力（每个列表最多 `16` 项，单个名称 `1..=64` 字节 ASCII `[A-Za-z0-9._-]`，非法声明在握手阶段返回 `INVALID_REQUEST`）。
- 服务端在 `ServerHello.capabilities` 返回当前实例及已认证租户后端实际启用的可选能力列表。若 `required_capabilities` 中任一项不在服务端已启用列表中，握手阶段直接拒绝并返回 `UNSUPPORTED_CAPABILITY`（`1004`）。
- 当前定义两项可选协议能力：
  - `producer_watermark_v1`：生产者幂等回执水位线协议与 `stream_era` 回退隔离（oneof `24`–`29`、`36`）；
  - `lease_fencing_v1`：跨机器租约控制面与同事务写入凭证校验（oneof `30`–`35` 以及写入请求的 `lease_fences` 字段）。
- **能力宣告与存储耐久性绑定**：
  - `MemoryBackend`（`storage.backend: "memory"`）无持久性，默认关闭 `producerWatermarkEnabled`（`false`）与 `leaseFencingEnabled`（`false`），避免非持久后端误向客户端宣告耐久能力；仅本地测试显式开启时才宣告。
  - PostgreSQL 持久后端（`storage.backend: "postgresRedis"`）默认启用两项能力，同时提供 `storage.producerWatermarkEnabled` 与 `storage.leaseFencingEnabled` 开关，允许运维在应用迁移 `018`–`020` 后、业务未切流前显式关闭任一能力。
  - 独立租约控制面进程 `tiangz-lease-authority`（`DbProxyServiceMode::LeaseAuthorityOnly`）仅宣告 `lease_fencing_v1`，拒绝一切数据面及生产者水位线 RPC（返回 `UNSUPPORTED_CAPABILITY` `1004`），部署运维见 [LeaseAuthority 运维指南](lease-authority-ops.md)。

升级方向是服务端先行：先完成服务端及其数据库迁移的受控切换（迁移 `018`–`020` 与回退限制见 [迁移 018–020 与回退限制](migrations-and-downgrade.md)），再更新客户端。新客户端要求精确的版本/指纹和 `supports_outbox_relay`，不会主动降级到旧服务端。A3 的候选跳过只保证继续寻找兼容服务端，不代表旧服务端可以处理新请求，也不保证混版本的存储/队列语义。所有候选均不兼容时应保留明确拒绝原因并修正部署版本，不能放宽握手检查来掩盖问题。

## 二十七类 RPC

当前 v2 协议在 `RequestEnvelope.body`（oneof `10`–`36`）中共定义 **27 类 RPC**（14 类基础快照/事务/交易 RPC + 7 类生产者水位线 RPC + 6 类跨机器租约权威 RPC）：

### 基础快照、事务与交易（oneof 10–23）

| RPC | oneof | 语义 |
| --- | :---: | --- |
| `LoadSnapshot` | 10 | 默认读取 PG 主库已提交状态；失败返回错误，缺失返回 None |
| `SaveSnapshot` | 11 | 幂等 PostgreSQL 快照提交（可选携带 `lease_fences`）；缓存失败由 durable repair 修复 |
| `EnqueueSnapshot` | 12 | 普通快照写入 Redis backlog 并按配置取得 AOF/内存 ACK；尚未落 PostgreSQL |
| `ApplyTransaction` | 13 | 单记录关键事务（可选携带 `lease_fences`），原子保存快照和第一次业务 result |
| `LoadTransaction` | 14 | 按 operation ID + RecordKey 读取单记录事务回执 |
| `ApplyMultiTransaction` | 15 | 同一 PostgreSQL 内最多 256 条记录整组 CAS/提交/回滚（可选携带 `lease_fences`） |
| `LoadMultiTransaction` | 16 | 按 operation ID + 完整 RecordKey 集合读取旧多记录事务回执（不查询生产者流回执） |
| `LoadMultiSnapshot` | 17 | 1..64 个唯一 RecordKey，保持顺序和缺失位置；默认整批一次 PG 查询，使用同一数据库快照 |
| `SaveMultiSnapshot` | 18 | 1..64 条独立普通写（支持批级与单条 `lease_fences`），逐条结果、允许部分成功，不提供跨记录原子性 |
| `EnqueueMultiSnapshot` | 19 | 1..64 条无 CAS 快照通过一个 Lua 脚本原子入 backlog，再等待确认 |
| `ApplyTradeTransaction` | 20 | 原子提交交易状态、多记录 CAS、平衡账本、Outbox、修复目标和 Receipt |
| `LoadTrade` | 21 | 按 trade ID 读取当前交易版本、状态和 Payload |
| `LoadTradeTransaction` | 22 | 按 operation ID + trade ID 读取第一次交易 Receipt |
| `CommitRecords` | 23 | 同一 PostgreSQL 内原子提交多记录快照、只追加事实、Outbox 和业务回执（可选携带 `lease_fences`） |

### 生产者幂等回执水位线（`producer_watermark_v1`，oneof 24–29、36）

| RPC | oneof | 语义 |
| --- | :---: | --- |
| `OpenProducerStream` | 24 | 打开或接管生产者写入流；先校验权威 `stream_era` 与 `owner_epoch`，若当前代次已封存则持久分配下一 `active_epoch` |
| `WriteProducerMultiTransaction` | 25 | 在水位线流内提交多记录原子事务（可选携带 `lease_fences`），首写与结果同事务落库，重复返回原结果，摘要不同返回冲突 |
| `GetProducerStreamResult` | 26 | 按 `(producer_id, epoch, seq)` 查询生产者流回执（独立于 `LoadMultiTransaction`）；已封代或 `seq <= W` 返回 `OPERATION_EXPIRED` |
| `SkipProducerStreamSeq` | 27 | 在同一流锁下显式将未生效的缺号 `seq` 占为 `SKIPPED` 终态，以解阻塞连续前缀水位线推进 |
| `AdvanceProducerWatermark` | 28 | 核对 `(expected_w, new_w]` 全部序号已终结后以 CAS 推进 `retired_through`（或 `observe_only` 下的 `observed_retired_through`） |
| `SealProducerEpoch` | 29 | 校验 `1..=last_seq` 全部终结且不存在 `seq > last_seq` 后封存代次，更新 `sealed_max_epoch / sealed_last_seq` 快路径并按代持久化到 `dbproxy_producer_sealed_epochs`（保留期满且该代结果已清后按批清理） |
| `RotateProducerStreamEra` | 36 | 数据库从备份回档后单调递增租户权威 `stream_era`，立即隔离旧写入方，直至恢复方显式携带新 `stream_era` 重开流 |

### 跨机器租约权威（`lease_fencing_v1`，oneof 30–35）

| RPC | oneof | 语义 |
| --- | :---: | --- |
| `AcquireLease` | 30 | 两段式接管第一阶段：校验可接管条件、单调递增资源 `epoch` 并置为 `pending`（按 `request_id` + 参数摘要幂等） |
| `ActivateLease` | 31 | 两段式接管第二阶段：安装目的端保护后以同一 `(authority_era, epoch, owner_instance)` 条件从 `pending` 切换为 `active` |
| `RenewLease` | 32 | 校验当前活跃所有者与 `(authority_era, epoch)` 后按权威数据库时钟延长 `expires_at_unix_ms` |
| `ReleaseLease` | 33 | 校验当前所有者与 `(authority_era, epoch)` 后主动释放为 `released`，保留最后 `epoch` 绝不归零 |
| `GetLease` | 34 | 查询资源当前租约记录以及权威 `authority_era`、`authority_writable`、`authority_now_unix_ms` |
| `RotateLeaseAuthorityEra` | 35 | 备份恢复或权威重建后单调递增租户 `authority_era`，并将全部 `pending`/`active` 租约置为 `released`（保留各资源 `epoch`） |

### 直接写入和缓存

`LoadSnapshotRequest`新增`allow_stale=false`及可选`min_revision`；`LoadMultiSnapshotRequest`新增`allow_stale=false`及`min_revisions`（空或与records等长，0为无下限）。默认不访问缓存。显式允许旧读时使用缓存；任一版本下限不满足则整批回源PG，不混合缓存与权威快照。PG仍低于下限或缺失时返回`STORAGE_UNAVAILABLE`，不无限等待。`storage.authoritativeReadNamespaces`额外禁止匹配namespace使用缓存，批量任一匹配则整批权威读取。完整边界及升级顺序见[默认读取契约](default-read-contract.md)。

`Save*` 与 `Apply*` 成功表示 PostgreSQL 权威事务已提交。Redis 快速回写失败不会改写这个事实，因为 `dbproxy_cache_repairs` 已在同一事务保存目标；worker 稍后补齐。客户端不需要仅为缓存失败重放权威业务操作。

### Enqueue ACK

`postgresRedis` 后端的 `Enqueue*` 按部署配置 `backlog.enqueueAck` 确认。默认 `aof` 在 Lua 入队后执行 `WAITAOF 1 0 2000`，等待 Redis 本地 AOF 落盘；此档 AOF 未启用、等待超时或 Redis 不可用会返回 `STORAGE_UNAVAILABLE`。`memory` 跳过 AOF 等待，写入 Redis 内存即成功，Redis 崩溃可能丢失尚未落盘的已确认入队。

两档都不表示 PostgreSQL 已提交，响应不携带确认档位，SDK/生成器不能单凭成功推断 AOF 耐久性；货币、背包、奖励、交易禁止走该路径。测试用 `storage.backend: "memory"` 是独立设置，只保存在 DBProxy 进程内，不提供 Redis AOF 或 PG 持久性保证。

### 多记录与交易

多记录请求按 `(namespace, key)` 规范化排序并拒绝重复项。所有锁、Revision 校验和最终带条件 mutation 在一个 PostgreSQL 事务中；任一冲突整组回滚。

交易状态允许新建为 Proposed/Escrowed，Proposed 转 Escrowed/Cancelled，Escrowed 转 Settled/Cancelled；终态不能继续迁移。每种 asset 的 Posting 金额必须零和。相同 operation ID 重试会逐项比较状态、记录、账本、Outbox 和 result，任何篡改均拒绝。

### 生产者幂等回执水位线（`producer_watermark_v1`）

- **保留命名空间与窗口上限**：生产者流按 `(tenant_id, producer_id, epoch, seq)` 唯一确定一次逻辑写入，映射为保留前缀 `tz:ps:v1:` 的操作号；非水位线旧入口（`ApplyTransaction` / `ApplyMultiTransaction` / `CommitRecords` / `ApplyTradeTransaction` 等）收到 `tz:ps:v1:` 前缀一律拒绝返回 `INVALID_REQUEST`（`1001`）。单流未确认窗口默认 `1024`，最大可配置 `65536`。
- **灰度与不可逆升级**：支持 `observe_only` 与 `enforce` 两种模式；数据库 CHECK 约束禁止在 `retired_through > 0` 或 `sealed_max_epoch > 0` 之后退回 `observe_only`（返回 `INVALID_REQUEST`）。关闭 `storage.producerWatermarkPurgeEnabled` 只停止物理删除，绝不停止 `OPERATION_EXPIRED` 拒绝。
- **按代持久封口记录（`dbproxy_producer_sealed_epochs`）与有界保留期清理**：封存代次时，除更新 `dbproxy_producer_streams.(sealed_max_epoch, sealed_last_seq)` 永久快路径外，还会将每一代的 `(tenant_id, producer_id, epoch, owner_epoch, last_seq, sealed_at)` 持久化到 `dbproxy_producer_sealed_epochs`。该历史表按 `storage.producerSealedEpochRetentionSecs`（默认 `604800` 秒 / 7 天，范围 `3600..=315360000`）有界保留，在同一维护连接的生产者清理周期内对 `sealed_at < cutoff` 且 `dbproxy_producer_results` 中该代次已无残留结果行的记录分批 `SKIP LOCKED` 清理。重封已封代次（`epoch <= sealed_max_epoch`）语义如下：
  - 若 `dbproxy_producer_sealed_epochs` 仍保留该代记录：携带一致 `last_seq` 返回幂等成功（`already_sealed = true`）；携带不一致 `last_seq` 确定返回 `ProducerSealedEpochConflict`（线协议错误码 `PRODUCER_WATERMARK_CONFLICT` `2009`）。
  - 若 `epoch == sealed_max_epoch`（即使对应表行已被清理）：继续命中 `dbproxy_producer_streams.(sealed_max_epoch, sealed_last_seq)` 快路径，同 `last_seq` 幂等成功、异 `last_seq` 返回 `PRODUCER_WATERMARK_CONFLICT`（`2009`）。
  - 若 `epoch < sealed_max_epoch` 且其表行已超保留期并被清理：确定返回 `OPERATION_EXPIRED`（`2007`），与结果表超期/退休后的语义一致。
  - 对已封代次或当前代次 `seq <= retired_through` 的迟到写入（`WriteProducerMultiTransaction`）、跳过（`SkipProducerStreamSeq`）或查询（`GetProducerStreamResult`）统一返回 `OPERATION_EXPIRED`（`2007`）。
- **服务端 `stream_era` 回退隔离与 `RotateProducerStreamEra`**：租户权威代次保存在 `dbproxy_producer_authorities.stream_era`（默认 `1`），每条流保存在 `dbproxy_producer_streams.stream_era`。调用 `RotateProducerStreamEra`（oneof `36`）会在 `FOR UPDATE` 下单调递增租户 `stream_era`，既有流保留旧 `stream_era` 从而立即隔离旧写入方。请求省略 `stream_era`（`None`）按 `1` 处理：未旋转（`authority_stream_era == 1`）时与旧客户端保持完全兼容；一旦旋转（`authority_stream_era >= 2`），`OpenProducerStream` 在任何 `INSERT` 或流状态变更前严格校验 `request.stream_era.unwrap_or(1) == authority_stream_era`，省略或携带过期 `stream_era` 的打开/续写（包括更高 `owner_epoch` 的既有流与备份后首次出现的新流）全部确定拒绝并返回 `PRODUCER_FENCED`（`2008`），直至恢复方核对业务基线后显式携带新 `stream_era` 重新打开流。
- **两套回执不互查**：`WriteProducerMultiTransaction` 将事务结果编码存入 `dbproxy_producer_results`，**不会写入**旧 `dbproxy_multi_transactions` 事务头表。因此 `GetProducerStreamResult` 与旧 `LoadMultiTransaction` 属于两套独立回执集合，**彼此不跨查**；生产者流结果未知时必须通过 `GetProducerStreamResult` 或原参数重试 `WriteProducerMultiTransaction` 恢复。

### 跨机器租约与同事务写入凭证（`lease_fencing_v1`）

- **两段式生命周期与单调代次**：获取方先调用 `AcquireLease` 取得新 `epoch` 的 `pending` 租约，安装本地与下游 fence 后再调用 `ActivateLease` 以同一 `(authority_era, epoch, owner_instance)` 切换为 `active`。释放与过期绝不删行或归零 `epoch`；权威只读、`pg_is_in_recovery()` 或失主时 fail-closed 返回 `LEASE_AUTHORITY_UNAVAILABLE`（`3002`）。
- **受保护写同事务凭证校验**：`SaveSnapshot`、`SaveMultiSnapshot`、`ApplyTransaction`、`ApplyMultiTransaction`、`CommitRecords`、`WriteProducerMultiTransaction` 均支持可选字段 `repeated LeaseFenceToken lease_fences`（单次请求上限 `MAX_LEASE_FENCES = 32`）。当 `lease_fences` 非空时，服务端要求后端已启用 `lease_fencing_v1`（否则返回 `UNSUPPORTED_CAPABILITY` `1004`），按 `(resource_type, resource_id)` UTF-8 序锁定对应租约行（共享 advisory lock + `FOR SHARE`，与租约接管排他锁互斥）并校验全部凭证处于当前 `authority_era`、`active` 状态、所有者匹配且未过期，任一失效整笔回滚并返回 `LEASE_FENCED`（`2011`）。
- **调用方携带责任（空 `lease_fences` 跳过校验）**：**是否携带 `lease_fences` 是调用方的责任**。DBProxy 不维护业务资源到 `RecordKey` 的归属映射，**任何 `lease_fences` 为空的写入请求都会直接跳过租约校验**。受保护资源的全部写路径（含迁移期旧节点）必须由业务侧统一约束携带对应凭证或通过能力协商隔离旧节点。

## 错误码

| 错误码 | 含义 | 调用方处理 |
| --- | --- | --- |
| `INVALID_REQUEST` (1001) | 缺字段、越界、重复记录、非法状态、非法能力声明、向旧入口传入保留前缀 `tz:ps:v1:`、流不存在或禁止从 `enforce` 降回 `observe_only` | 修代码，不盲目重试 |
| `UNAUTHORIZED` (1002) | 内部令牌不匹配 | 修部署密钥 |
| `PROTOCOL_MISMATCH` (1003) | 版本或 fingerprint 不匹配 | 部署匹配 SDK/服务端 |
| `UNSUPPORTED_CAPABILITY` (1004) | 握手 `required_capabilities` 缺失、后端未启用 `producer_watermark_v1` / `lease_fencing_v1`，或向 `LeaseAuthorityOnly` 实例发送数据面 RPC | 检查后端持久化类型、能力开关或目标服务地址，不盲目重试 |
| `REVISION_CONFLICT` (2001) | Record CAS 失败 | 读取实际版本，业务重新决策并使用新操作 ID |
| `IDEMPOTENCY_CONFLICT` (2002) | request ID 被用于不同快照请求 | 修 ID/重试逻辑 |
| `OPERATION_CONFLICT` (2003) | operation ID 内容、请求摘要或事务类型不同（含同 `(producer_id, epoch, seq)` 摘要冲突与不可变追加事实键冲突） | 修 ID/重试逻辑 |
| `TRADE_CONFLICT` (2004) | 交易版本或状态冲突 | 重新加载交易并由业务决策 |
| `LEDGER_CONFLICT` (2005) | Posting ID 已被其他已提交操作占用 | 修交易计划；非法/不平衡请求返回 `INVALID_REQUEST` |
| `OUTBOX_CONFLICT` (2006) | Event ID 已被其他已提交操作占用 | 修事件计划；非法事件返回 `INVALID_REQUEST` |
| `OPERATION_EXPIRED` (2007) | ① 多记录事务操作号用过但回执已退休；② 生产者水位线写入/跳过/查询命中已封代次（`epoch <= sealed_max_epoch`）或已退休序号（`seq <= retired_through`）；③ 重封已被保留期清理的更早历史已封代次（`epoch < sealed_max_epoch` 且 `dbproxy_producer_sealed_epochs` 行已清） | 结果不可再从活跃回执或历史封代记录重放，**不能当成没执行过**；不要换新操作号重做，按业务持久确认或权威状态核对。旧客户端不认识该码会按 `INTERNAL`（结果未知）处理 |
| `PRODUCER_FENCED` (2008) | 生产者 `owner_epoch` 已过期（`ProducerOwnerEpochStale`），或租户权威 `stream_era` 已旋转导致旧流/省略 `stream_era` 被隔离（`ProducerStreamEraStale`；当前两类原因共用本错误码，拆分已登记至 [v0.8 复评遗留清单](migrations-and-downgrade.md#5-遗留与后续v08-复评登记不阻断合入)） | 停止旧写入方；确认恢复基线后以更高 `owner_epoch` 及最新 `stream_era` 调用 `OpenProducerStream` |
| `PRODUCER_WATERMARK_CONFLICT` (2009) | 水位线 CAS 冲突（`ProducerWatermarkConflict`）、连续前缀缺号（`ProducerWatermarkGap`）、封代 `last_seq` 小于已落盘最大序号（`ProducerSealExceedsLastSeq`）或重封已封代次携带不同 `last_seq`（`ProducerSealedEpochConflict`） | 重新读取流状态/补齐缺号（重试或 `SkipProducerStreamSeq`），再按实际状态推进或封代 |
| `PRODUCER_WINDOW_EXCEEDED` (2010) | 写入/跳过/查询序号超出未确认准入窗口（`ProducerWindowExceeded`），或指向尚未分配的未来代次（`ProducerEpochNotAllocated`） | 先推进已确认连续前缀水位线或正确打开/接管对应代次后再发新序号 |
| `LEASE_FENCED` (2011) | 租约不存在、非 `active`、已过期，或 `authority_era` / `epoch` / `owner_instance` 不匹配（`LeaseFenced`） | 立即停止旧持有者副作用；确认所有权后重新 `AcquireLease` → `ActivateLease` 获取新凭证 |
| `LEASE_CONFLICT` (2012) | 租约当前被其他未过期持有者占用（`LeaseHeldByOther`），或同 `request_id` 携带不同参数摘要（`LeaseRequestConflict`） | 占用冲突按业务退避或等待到期；参数摘要冲突需修复请求构造与 `request_id` 复用逻辑 |
| `STORAGE_UNAVAILABLE` (3001) | PostgreSQL/Redis/AOF 当前无法完成路径 | 保留原幂等 ID，退避重试 |
| `LEASE_AUTHORITY_UNAVAILABLE` (3002) | 租约权威本地只读、PostgreSQL 处于 `pg_is_in_recovery()` 或 `dbproxy_lease_authorities.writable = false`（失主/不可写） | Fail-closed：按保守本地期限停止新副作用，保留原 `request_id`/`operation_id` 等待权威恢复后核对或重试，严禁降级为本地授予 |
| `INTERNAL` (9000) | 服务端持久化不变量损坏、单调代次耗尽或归档完整性校验异常 | 告警并人工排查 |

## 连接、并发和 Endpoint

`server.maxConnections` 默认 256，必须为正数；每个实例独立限制 TCP 连接总数，包含尚未认证的握手。accept 后先尝试取得名额，满额直接关闭连接，不读取帧、不创建连接任务，也不发送握手成功。正常断开、握手失败/超时、任务 panic 或取消均释放名额。`dbproxy_connections_rejected_total` 记录容量拒绝，`dbproxy_connections_limit` 给出上限；认证失败仍使用握手拒绝指标。根据客户端池总连接数及 `maxFrameBytes` 的内存预算设置上限，不能把玩家数直接当作连接数。观测 HTTP 端口不占业务连接名额。

一条连接可同时有多个在途请求（2026-09-19）。服务端 `server.maxInFlightPerConnection`（默认64，1..=4096）限制每条连接同时处理的请求数，满额时暂停读取该连接；客户端 `ClientConfig::max_in_flight`（默认64）限制发出未回的请求数，超出在客户端排队。响应按完成顺序返回、以 `rpc_id` 对应，协议格式不变。**顺序保证只针对同一连接上共享键的请求**：涉及同一 RecordKey、operation ID 或 trade ID 的请求按到达顺序执行，前一个执行完后一个才开始；不相关的请求并发执行。连接池把同一记录稳定路由到同一连接，所以业务按调用顺序发出的同一记录写入仍按序落库。不同连接之间没有顺序保证，与此前相同。

单个请求超时不再废弃整条连接：发出后该连接若收到过任何其他响应，只算这个请求慢，迟到的响应被丢弃；发出后整条连接一帧未收到才判定失效并换连接，旧连接上已发出的请求仍可收到结果。写入中途失败或被取消会关闭写端，服务端据此结束连接。服务端某个请求 panic 只让该请求收到 `INTERNAL`（结果未知，按原幂等 ID 重试），同连接其他请求不受影响。连接关闭或停机时，服务端先执行完已接收的请求并尽量写回响应。旧客户端（一次一个请求）与新服务端、新客户端与旧服务端（逐个处理）都兼容。`DbProxyClientPool::connect` 按 RecordKey 在一组共享读写连接中稳定路由，保持原有连接数和顺序语义；`connect_split(read_size, write_size)` 使用两组物理连接，读查询进入 read pool，写入、事务和 enqueue 进入 write pool，避免慢写造成跨用途队头阻塞。它不替代业务锁或 revision/CAS。服务端再按记录或 operation ID 路由到独立存储 shard。

Rust 客户端接收有序 Endpoint 列表。初次连接和故障重连都跳过不可达候选，以及握手阶段的认证拒绝、协议拒绝、指纹或 Relay 能力不匹配；仍严格验证每个候选，不降低协议或认证要求。候选握手拒绝继续记录为 `Rejected`，不会改记为 `Unavailable`；全部候选失败时优先返回拒绝原因，避免被后续网络错误覆盖。端点无关的本地配置错误立即失败。业务 RPC 阶段的 Remote 错误（包括 Unauthorized、Revision/Operation/Trade 冲突）不触发切换。所有候选都必须共享同一 PostgreSQL/Redis，否则幂等和 Revision 契约不成立。

PostgreSQL 已断连接在下一次操作前做 2 秒有界重连；当前失败写不在底层自动重放。Redis 使用 connection manager 自动重连。调用方仍是唯一有权根据业务语义决定是否以原 ID 重试的一方。

## 当前未覆盖

- TLS/mTLS、令牌轮换、同表租户隔离和请求速率/CPU/内存配额；多后端租户绑定及连接额度已提供，真实存储多租户验收待补；
- 协议双版本滚动窗口；
- 跨 PostgreSQL database/cluster 的分布式事务；
- Outbox 下游消费组和消费者实现；
- 不可变事实归档的服务端网络 RPC、独立运维 CLI 与 `CommitRecords` 写入切换（当前五阶段归档与跨冷热索引引擎位于 `PostgresSnapshotStore` 存储 API 层，详见 [迁移 018–020 与回退限制](migrations-and-downgrade.md#4-不可变事实归档的切换顺序与演进状态)）；
- 其他表分区和物理分库。`dbproxy_snapshots` 的库内 HASH 分区对协议透明。
