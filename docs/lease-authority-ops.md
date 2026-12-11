# 跨机器租约控制面（`tiangz-lease-authority`）运维指南

本文说明独立跨机器租约权威服务 `tiangz-lease-authority`（源码入口 [tiangz_lease_authority.rs](../crates/dbproxy-server/src/bin/tiangz_lease_authority.rs)）的部署边界、命令行参数、分片与锁序、只读/失主故障保护、备份恢复 `RotateLeaseAuthorityEra` 流程及 `dbproxy_lease_requests` 后台清理运维。

- 线协议与错误码见 [网络协议 v2](network-protocol.md)
- 数据库迁移 `020`、回执保留期与回退限制见 [迁移 018–020 与回退限制](migrations-and-downgrade.md)
- 真实 PostgreSQL 18.6 验收证据见 [v0.8 PostgreSQL 18.6 验收报告](acceptance/acceptance-v0.8-postgres-20261211.md)

## 1. 服务定位与运行模式

`tiangz-lease-authority` 是与 `tiangz-dbproxy-server` 数据面解耦的独立租约控制面进程：

- 运行于 `DbProxyServiceMode::LeaseAuthorityOnly` 模式，握手仅宣告 `lease_fencing_v1` 能力；
- 仅开放六类租约控制面 RPC：`AcquireLease`、`ActivateLease`、`RenewLease`、`ReleaseLease`、`GetLease`、`RotateLeaseAuthorityEra`；
- 收到任何数据面读写或生产者水位线 RPC 时，显式返回 `UNSUPPORTED_CAPABILITY`（`1004`），绝不静默降级；
- 纯 PostgreSQL 持久化（通过 `PostgresLeaseAuthorityBackend`），**不依赖 Redis**；
- 与 DBProxy 数据面共享同一 PostgreSQL 数据库中的租约表（迁移 `020`），使数据面受保护写入能够在同一数据库事务内校验 `LeaseFenceToken` 并与接管严格互斥。

> **调用方责任边界**：`LeaseAuthority` 与 DBProxy 只保证**携带了 `lease_fences` 凭证**的受保护写相互互斥；DBProxy 不维护业务资源到 `RecordKey` 的映射表，任何 `lease_fences` 为空的写入请求都会跳过租约校验。

## 2. 启动参数与环境变量

构建与离线配置检查：

```powershell
cargo build --release -p tiangz-dbproxy-server --bin tiangz-lease-authority
./target/release/tiangz-lease-authority --check-config --listen 127.0.0.1:41051 --postgres-url-env TIANGZ_LEASE_AUTHORITY_POSTGRES_URL
```

所有认证令牌与数据库连接串**仅通过环境变量注入**，不接受明文命令行参数：

| 参数 | 默认值 | 取值范围 / 约束 | 说明 |
| --- | --- | --- | --- |
| `--listen <ADDR>` | `127.0.0.1:41051` | 合法 `SocketAddr` | TCP 协议监听地址 |
| `--observability <ADDR>` | 未启用 | 合法 `SocketAddr` | 可选 HTTP `/live`、`/ready`、`/dependencies`、`/metrics` 监听地址 |
| `--auth-token-env <VAR>` | `TIANGZ_LEASE_AUTHORITY_AUTH_TOKEN` | 非空环境变量名 | 持有内部认证令牌的环境变量名 |
| `--postgres-url-env <VAR>` | `TIANGZ_LEASE_AUTHORITY_POSTGRES_URL`（未传 `--memory` 时默认） | 非空环境变量名；与 `--memory` 互斥 | 持有 PostgreSQL 连接串的环境变量名 |
| `--memory` | `false` | 与 `--postgres-url-env` 互斥 | 使用易失内存后端（**仅限本地开发与集成测试**） |
| `--shards <N>` | `2` | `1..=64` | PostgreSQL 请求连接分片数（另加 1 条独立维护连接供回执清理使用） |
| `--lease-request-retention-secs <N>` | `86400`（24 小时） | `1..=315360000` | `dbproxy_lease_requests` 幂等回执保留秒数 |
| `--lease-request-purge-batch-size <N>` | `500` | `1..=10000` | 单批清理过期租约回执的最大行数 |
| `--lease-request-purge-interval-secs <N>` | `30` | `1..=86400` | 过期租约回执清理任务轮询间隔（秒） |
| `--disable-lease-request-purge` | 未禁用（默认开启清理） | 布尔开关 | 关闭后台 `dbproxy_lease_requests` 清理 worker |
| `--check-config` | `false` | 布尔开关 | 仅校验 CLI 参数合法性，不读取环境变量密钥、不打开网络连接 |
| `--help` / `-h` | — | — | 打印帮助信息并退出 |

## 3. `--memory` 与 `--postgres-url-env` 的差别

| 维度 | `--postgres-url-env`（生产持久模式） | `--memory`（本地测试模式） |
| --- | --- | --- |
| 底层实现 | `PostgresLeaseAuthorityBackend`（连接真实 PostgreSQL，执行包含迁移 `020` 与 28 表 / 30 项辅助索引检查） | `MemoryLeaseAuthorityBackend` + `MemoryLeaseStore`（进程内互斥锁表） |
| 持久化与跨进程共享 | 持久化到 PostgreSQL；与连接同一 PG 的 `tiangz-dbproxy-server` 数据面共享同一事务边界 | 易失，进程退出即丢全部租约、代次与 `authority_era`；独立进程与外部数据面不共享内存状态 |
| 只读 / 失主保护 | 校验进程本地只读位、`pg_is_in_recovery()` 与 `dbproxy_lease_authorities.writable` | 仅校验进程内模拟的可写状态，无真实数据库仲裁 |
| 适用场景 | 正式环境、真实故障切换与跨机器接管验收 | 仅限本地单机联调与无数据库单元测试；**严禁用于生产** |

> **与 `tiangz-dbproxy-server` 内存后端的区别**：在完整数据面进程 `tiangz-dbproxy-server` 中，`storage.backend: "memory"` 的 `MemoryBackend` 因无持久性，默认将 `producerWatermarkEnabled` 与 `leaseFencingEnabled` 均为 `false`（不对外宣告持久能力，仅在配置或测试 builder 中显式开启时启用）；而独立 `tiangz-lease-authority --memory` 是显式指定的测试控制面进程，其 `supports_lease_fencing()` 硬编码返回 `true` 并宣告 `lease_fencing_v1`（已登记至 [v0.8 复评遗留清单](migrations-and-downgrade.md#5-遗留与后续v08-复评登记不阻断合入)），**严禁用于生产**。

## 4. 租户、资源分片与数据库锁序

- **租户与资源键**：租户 `tenant_id` 由已认证连接令牌绑定（单实例默认 `"default"`，多租户模式通过 `LeaseAuthorityService::bind_tenants` 绑定各租户后端）；资源唯一键为 `(tenant_id, resource_type, resource_id)`。
- **连接分片**：`PostgresLeaseAuthorityBackend::connect` 建立 `shards` 条业务连接与 1 条独立 `maintenance` 连接（共 `shards + 1` 条 PostgreSQL 连接）。shard 0 在启动时执行迁移与全库索引校验，其余分片与维护连接使用 `connect_existing`。
  - `AcquireLease`、`ActivateLease`、`RenewLease`、`ReleaseLease`、`GetLease` 按 `(resource_type, resource_id)` 哈希路由到固定分片 `shards[hash % shards.len()]`；
  - `RotateLeaseAuthorityEra` 固定路由到 `shards[0]`；
  - `purge_expired_lease_requests` 固定在独立 `maintenance` 连接上运行，不阻塞在线租约操作。
- **防死锁固定全局锁序**：
  1. `dbproxy_lease_authorities(tenant_id)`：常规租约操作与受保护写取 `FOR SHARE`；`RotateLeaseAuthorityEra` 取 `FOR UPDATE`；
  2. `dbproxy_resource_leases(tenant_id, resource_type, resource_id)`：多资源按 UTF-8 字节序 `(resource_type, resource_id)` 升序加锁；受保护写取共享事务级 advisory lock + `FOR SHARE`（同资源并发写不互堵），租约变更取排他事务级 advisory lock + `FOR UPDATE`（与受保护写严格互斥）；
  3. 业务数据表（`dbproxy_producer_streams` → `dbproxy_operation_claims` → 按序 `dbproxy_snapshots` / `dbproxy_outbox`）。

## 5. 只读、恢复态与失主时的 Fail-Closed 行为

生产部署要求 PostgreSQL 集群具备单一权威可写主且已确认提交不会在受支持故障切换中回退。所有授予、激活、续租、释放、旋转与受保护写凭证校验都执行严格的 **fail-closed** 检查（`require_writable_authority_for_share` 与线性化点二次校验 `query_linearized_authority_clock`）：

1. 进程本地标记 `local_writable == false` → 拒绝并返回 `LEASE_AUTHORITY_UNAVAILABLE`（`3002`）；
2. PostgreSQL `SELECT pg_is_in_recovery()` 返回 `true`（只读备库或恢复态）→ 拒绝并返回 `LEASE_AUTHORITY_UNAVAILABLE`（`3002`）；
3. 租户权威行 `dbproxy_lease_authorities.writable == false`（运维手工置为只读维护）→ 拒绝并返回 `LEASE_AUTHORITY_UNAVAILABLE`（`3002`）；
4. 取得全部权威与资源行锁后的线性化点再次采集 PostgreSQL `clock_timestamp()` 并复查 `pg_is_in_recovery()`，防止加锁等待期间发生主备切换。

**红线**：权威不可写或失主时，服务端**绝不降级为本地授予**；调用方收到 `LEASE_AUTHORITY_UNAVAILABLE`（`3002`）或超时时，必须按保守本地截止点停止产生新副作用，对结果未知的请求携带原 `request_id` / `operation_id` 重试或查询，不得擅自认为租约继续有效。`GetLease` 响应返回 `authority_era`、`authority_writable` 与 `authority_now_unix_ms`，供客户端和监控诊断当前权威状态。

## 6. 备份恢复与 `RotateLeaseAuthorityEra` 运维流程

当 PostgreSQL 从历史备份回档或权威实例重建时，旧备份可能包含已经过期或被后继者接管前的租约记录，直接放行流量会导致旧持有者凭旧凭证复活写入。必须严格按以下顺序执行恢复：

1. **隔离旧权威与旧写入方**：停止所有可能仍持有旧代次凭证的业务实例与旧控制面进程，或先通过 `dbproxy_lease_authorities.writable = false` 保持权威只读，阻止任何新授予与受保护写。
2. **确认恢复库为唯一可写主**：校验新主库 `pg_is_in_recovery() = false`、迁移版本与 `check_schema_indexes` 全部通过，并将权威恢复为可写。
3. **执行 `RotateLeaseAuthorityEra`**：向 `tiangz-lease-authority`（或数据面同库实例）发送 `RotateLeaseAuthorityEraRequest { reason }`（带清晰审计原因，例如 `"backup-restore-2026-12-11"`）。
   - 服务端对 `dbproxy_lease_authorities(tenant_id)` 加 `FOR UPDATE`，将 `authority_era` 单调递增 `+1`；
   - 同步将该租户下全部 `state IN ('pending', 'active')` 的资源租约置为 `released`、`revision = revision + 1`、`expires_at_unix_ms = LEAST(expires_at_unix_ms, now)`，**完整保留每条资源的单调 `epoch` 绝不删行或归零**；
   - 返回 `previous_authority_era`、`new_authority_era`、`invalidated_leases` 与 `rotated_at_unix_ms`。
4. **同步隔离生产者流（若启用 `producer_watermark_v1`）**：执行 `RotateProducerStreamEra(reason)` 递增租户 `stream_era`，确保旧生产者无法在未显式携带新 `stream_era` 的情况下续写或重开流。
5. **核对并重新授予**：核对外部已生效的业务效果与对账基线后，恢复业务节点上线；所有资源所有者必须通过两段式 `AcquireLease`（`pending`）→ 安装本地与下游 fence → `ActivateLease`（`active`）重新获取基于 `new_authority_era` 的租约。任何仍携带旧 `authority_era` 的迟到写入都会在数据库事务内确定返回 `LEASE_FENCED`（`2011`）。

## 7. `dbproxy_lease_requests` 清理 Worker 运维与观测

- **运行机制**：默认开启后台任务 `run_lease_request_purge_worker`，在独立 `maintenance` 连接上周期执行 `crates/dbproxy-storage/src/lease_request_purge.sql`（`SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='100ms'`），按 `dbproxy_lease_requests_created_at` 索引分批删除严格早于 `now - retention` 的回执（`FOR UPDATE SKIP LOCKED LIMIT $2`）。
- **时钟来源与保留期下限注意**：清理截止点 `cutoff_ms` 由控制面/服务端进程墙钟（`SystemTime::now()`）减去保留时长计算，而表内 `created_at` 由 PostgreSQL `clock_timestamp()` 生成；两主机时钟偏差仅平移有效保留窗口，建议部署节点保持 NTP 同步。另注意当前参数允许下限为 `1` 秒（尚未强制 `>= 3600s` 护栏），运维配置 `leaseRequestRetentionSecs` / `--lease-request-retention-secs` 时**必须明显大于最大租约 TTL（`MAX_LEASE_TTL_MS = 3600s`）**，避免租约存续期内的同 `request_id` 重放被当成新请求处理（相关非阻断跟踪项见 [v0.8 复评遗留清单](migrations-and-downgrade.md#5-遗留与后续v08-复评登记不阻断合入)）。
- **多实例共库部署**：多个 `tiangz-lease-authority` 或 `tiangz-dbproxy-server` 实例共享同一数据库时，`FOR UPDATE SKIP LOCKED` 保证并发清理互不阻塞、不重复删除；但各实例应配置相同的 `--lease-request-retention-secs` / `storage.leaseRequestRetentionSecs`，否则保留期较短的实例会决定实际最早删除时间。如希望由单一组件集中清理，可在其余实例上关闭清理开关（`--disable-lease-request-purge` 或 `storage.leaseRequestPurgeEnabled: false`），但**不可全部关闭**，否则 `dbproxy_lease_requests` 会随续租无界增长。
- **监控指标（`--observability` `/metrics`）**：
  - `dbproxy_lease_request_purge_batches_total`：累计清理批次数；
  - `dbproxy_lease_request_purge_deleted_total`：累计删除过期租约回执行数；
  - `dbproxy_lease_request_purge_failures_total`：累计清理失败次数（持续增长时检查维护连接、锁等待或主库只读状态）。
- **优雅停机**：进程监听 Unix `SIGTERM` / `SIGINT`（Windows 监听 `Ctrl+C`），收到信号后标记 `/ready` 停止接新流，排空在途租约请求，等待清理 worker 与观测服务停止后打印 `tiangz-lease-authority stopped` 退出。
