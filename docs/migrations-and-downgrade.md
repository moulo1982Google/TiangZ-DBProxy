# 数据库迁移 018–020、回执保留期与回退限制

本文记录 `v0.8` 演进引入的 PostgreSQL 迁移 `018`、`019`、`020`、启动索引校验范围、各类回执清理策略、**不可逆回退限制**以及不可变事实归档的切换与演进状态。

- 协议与错误码契约见 [网络协议 v2](network-protocol.md)
- 独立租约控制面部署与恢复见 [LeaseAuthority 运维指南](lease-authority-ops.md)
- 既有普通回执与多记录事务回执清理见 [记录删除与幂等回执保留期](record-deletion-and-receipt-retention.md)
- 真实 PostgreSQL 18.6 集成验收证据见 [v0.8 PostgreSQL 18.6 验收报告](acceptance/acceptance-v0.8-postgres-20261211.md)

## 1. 迁移清单（无 DOWN 迁移）

DBProxy 的数据库结构只做单向演进，**不提供 DOWN 迁移**。所有迁移文件按版本号顺序登记在 `dbproxy_schema_migrations`，并在一次性事务中执行；迁移 `018`–`020` 均不修改既有 `dbproxy_snapshots` 父表及 32 个 HASH 分区，也不修改既有 `dbproxy_append_records` 与 `dbproxy_multi_transaction_effects` 的不可变触发器。

| 迁移文件 | 新增表 | 新增关键索引 / 约束 | 用途 |
| --- | --- | --- | --- |
| `018_producer_watermarks.sql` | `dbproxy_producer_authorities`<br>`dbproxy_producer_streams`<br>`dbproxy_producer_sealed_epochs`<br>`dbproxy_producer_results` | `dbproxy_producer_results_tenant_operation_id_key`（UNIQUE）<br>`dbproxy_producer_results_operation_id`<br>`dbproxy_producer_results_purge_scan`<br>CHECK 禁止 `retired_through > 0` 或 `sealed_max_epoch > 0` 后退回 `observe_only` | 生产者流权威代次 `stream_era`（回退隔离）、流元数据、按代封口 `last_seq` 记录与活动窗口结果分表 |
| `019_immutable_fact_archive.sql` | `dbproxy_fact_archive_partitions`<br>`dbproxy_fact_archive_index`<br>`dbproxy_append_fact_hot_entries` | `dbproxy_fact_archive_partitions_state`<br>`dbproxy_fact_archive_index_operation`<br>`dbproxy_fact_archive_index_partition`<br>`dbproxy_append_fact_hot_entries_operation`<br>`dbproxy_append_fact_hot_entries_key`<br>永久索引不可删改触发器 + 热副本受控摘除触发器（`dbproxy.fact_archive_controlled_detach = 'on'`） | 不可变追加事实的五阶段冷热分区目录、跨冷热永久唯一索引与可受控摘除热承载表 |
| `020_lease_authority.sql` | `dbproxy_lease_authorities`<br>`dbproxy_resource_leases`<br>`dbproxy_lease_requests` | `dbproxy_resource_leases_state_expiry`<br>`dbproxy_lease_requests_created_at` | 跨机器租约权威代次与可写标记、资源单调代次租约行、租约控制面幂等请求回执 |

升级至迁移 `020` 后，启动结构检查与只读巡检 `check_schema_indexes` 共核对 **28 张表主键、29 项辅助/唯一索引与 32 个快照分区主键**（源码清单见 [schema_indexes.rs](../crates/dbproxy-storage/src/schema_indexes.rs)）。

### 能力开关与灰度上线

应用迁移 `018`–`020` 后，PostgreSQL 后端默认开启两项新能力，但支持在业务未切流前通过配置显式关闭：

- `storage.producerWatermarkEnabled`（`postgresRedis` 默认 `true`，`memory` 默认 `false`）：控制 `producer_watermark_v1` 能力宣告与 RPC 准入。
- `storage.leaseFencingEnabled`（`postgresRedis` 默认 `true`，`memory` 默认 `false`）：控制 `lease_fencing_v1` 能力宣告与租约/凭证校验。
- `storage.producerWatermarkPurgeEnabled`（`postgresRedis` 默认 `true`）：仅控制已退休生产者回执的后台物理删除，关闭后**绝不停止**服务端对 `seq <= retired_through` 与 `epoch <= sealed_max_epoch` 的 `OPERATION_EXPIRED` 拒绝。

## 2. 已核实的回退限制（禁止直接降级回 `0.7.x`）

一旦数据库执行了迁移 `018`–`020` 并写入过相关表数据，**不得将服务端直接回退到 `0.7.x` 二进制**。除“无 DOWN 迁移”与旧版本无法识别新协议/水位线外，代码已核实存在以下两条确定性破坏路径：

1. **迁移 019 外键阻断旧版多记录事务回执退休（持续外键违例）**
   - `crates/dbproxy-storage/migrations/019_immutable_fact_archive.sql` 第 65 行（`dbproxy_fact_archive_index.operation_id`）与第 125 行（`dbproxy_append_fact_hot_entries.operation_id`）均以 `REFERENCES dbproxy_operation_claims(operation_id)` 建外键，且**未声明 `ON DELETE` 子句**（PostgreSQL 默认为 `NO ACTION`）。
   - 新版 `operation_retirement.sql` 与 `operation_claim_purge.sql` 已显式加入 `AND NOT EXISTS (SELECT 1 FROM dbproxy_fact_archive_index AS fact_index WHERE fact_index.operation_id = claim.operation_id)` 排除条件；但旧版 `0.7.x` 的退休与清理 SQL **不包含该排除条件**。
   - 回退到 `0.7.x` 后，只要后台清理批命中任意一条被归档表引用的 `operation_id`，整批 `DELETE` 就会因外键约束违例失败，导致多记录事务回执退休与标记清理持续报错阻塞。

2. **旧版退休 SQL 未排除 `tz:ps:v1:` 前缀导致生产者操作号跨种类冲突保护失效**
   - 生产者水位线流统一使用保留前缀 `tz:ps:v1:` 映射到 `dbproxy_operation_claims`，其生命周期由水位线推进与封代驱动，通过 `producer_result_purge.sql` 清理，而不是按固定时间 TTL 退休。
   - 新版 `operation_retirement.sql` 与 `operation_claim_purge.sql` 均显式排除了 `claim.operation_id NOT LIKE 'tz:ps:v1:%'`（且退休 SQL 同时排除 `NOT EXISTS (... dbproxy_producer_results ...)`）；但旧版 `0.7.x` 的退休 SQL **没有该排除条件**。
   - 回退到 `0.7.x` 后，旧后台任务会按时间 TTL 退休并删除 `tz:ps:v1:*` 的 `dbproxy_operation_claims` 行。尽管 `dbproxy_producer_results` 对 `dbproxy_operation_claims` 没有外键（不会级联删除结果表行），但全局 `claim_operation` 提供的“同 `operation_id` 跨事务种类冲突保护”会被破坏。

> **升级与回滚前检查**：上线前必须先完整备份可回放的 PostgreSQL 快照；若需在业务未启用新能力前保留回滚窗口，应在启用迁移前演练并先保持 `producerWatermarkEnabled: false` / `leaseFencingEnabled: false`。一旦库中写入了 `dbproxy_producer_streams`、`dbproxy_fact_archive_index` 或 `dbproxy_resource_leases` 数据，只允许向前修复（roll-forward）或通过备份回档 + 隔离旧写入方 + `RotateLeaseAuthorityEra` / `RotateProducerStreamEra` 恢复。

## 3. 回执保留期与后台清理汇总

### 3.1 `dbproxy_lease_requests` 租约幂等回执保留期与清理

每一次成功的 `AcquireLease`、`ActivateLease`、`RenewLease`、`ReleaseLease` 都会在 `dbproxy_lease_requests` 写入一行幂等回执。为防止周期性续租导致该表无界增长，服务端（`tiangz-dbproxy-server`）与独立租约权威二进制（`tiangz-lease-authority`）均内置了有界后台清理任务 `run_lease_request_purge_worker`。

- **SQL 与锁语义**：`crates/dbproxy-storage/src/lease_request_purge.sql` 在独立维护连接上执行（不占用业务请求分片连接），事务内设置 `SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='100ms'`，仅删除严格早于保留截止点（`created_at < cutoff`）的行，走 `dbproxy_lease_requests_created_at` 索引并使用 `ORDER BY created_at, tenant_id, resource_type, resource_id, request_id FOR UPDATE SKIP LOCKED LIMIT $2`。
- **调度节奏**：单批删满 `batch_size` 时按 `min(1s, interval)` 加速追平；未删满时按 `interval` 轮询；清理失败时按 `max(60s, interval)` 退避重试。
- **配置项（`dbproxy-server` 的 `storage` 段，适用于 `postgresRedis`）**：

| 配置项 | 默认值 | 允许范围 | 说明 |
| --- | --- | --- | --- |
| `leaseRequestPurgeEnabled` | `true` | 布尔 | 是否启动过期 `dbproxy_lease_requests` 后台清理任务 |
| `leaseRequestRetentionSecs` | `86400`（24 小时） | `1..=315360000` | 租约幂等回执保留秒数，须长于调用方复用同一 `request_id` 重试的最大窗口 |
| `leaseRequestPurgeBatchSize` | `500` | `1..=10000` | 单批最大删除行数 |
| `leaseRequestPurgeIntervalSecs` | `30` | `1..=86400` | 空闲轮询间隔秒数 |

独立 `tiangz-lease-authority` 二进制对应的命令行参数见 [LeaseAuthority 运维指南](lease-authority-ops.md#2-启动参数与环境变量)。

- **Prometheus 指标**：
  - `dbproxy_lease_request_purge_batches_total`
  - `dbproxy_lease_request_purge_deleted_total`
  - `dbproxy_lease_request_purge_failures_total`

### 3.2 生产者水位线回执清理

- `producer_result_purge.sql` 在独立维护连接上按 `dbproxy_producer_results_purge_scan` 索引清理已满足 `epoch <= sealed_max_epoch` 或 `epoch = active_epoch AND seq <= retired_through` 的合格回执，每批上限默认 `500`（`FOR UPDATE OF pr SKIP LOCKED LIMIT $1`，`statement_timeout='5s'`、`lock_timeout='100ms'`），并同步回收已无其他存活引用且未被 `dbproxy_fact_archive_index` 引用的 `dbproxy_operation_claims` 行。
- 满批间隔 1 秒追平，未满批间隔 30 秒，失败 60 秒重试；`observe_only` 模式下 `retired_through` 恒为 0，绝不误删未确认回执。
- Prometheus 指标：`dbproxy_producer_result_purge_batches_total`、`dbproxy_producer_result_purge_deleted_total`、`dbproxy_producer_result_purge_failures_total`。

### 3.3 全表回执清理职责对照

| 表 | 清理机制 | 驱动条件 |
| --- | --- | --- |
| `dbproxy_idempotency` | 普通回执清理任务 | `recorded_at` 超过 `storage.receiptRetentionHours`（默认 24 小时） |
| `dbproxy_multi_transactions`(+records) | 多记录事务退休任务 | 无提交效果且 `claimed_at` 超过 `storage.operationReceiptRetentionDays`（默认 30 天），排除 `tz:ps:v1:%` 与归档索引引用 |
| `dbproxy_operation_claims` | 退休标记清理 / 生产者回执清理 | 普通多记录标记超过 `storage.retiredOperationRetentionDays`（默认 7 天）；生产者 `tz:ps:v1:%` 仅随合格回执清理；被 `dbproxy_fact_archive_index` 引用的行永不清理 |
| `dbproxy_producer_results` | `producer_result_purge.sql` | 仅清理已封代次或 `seq <= retired_through`，受 `producerWatermarkPurgeEnabled` 控制 |
| `dbproxy_lease_requests` | `lease_request_purge.sql` | `created_at` 早于 `leaseRequestRetentionSecs`（默认 86400 秒），受 `leaseRequestPurgeEnabled` 控制 |

## 4. 不可变事实归档的切换顺序与演进状态

### 4.1 跨表唯一性与切换顺序（`dbproxy_append_records` → `dbproxy_fact_archive_index`）

- 迁移 `019` 引入的永久唯一索引 `dbproxy_fact_archive_index (namespace, record_key)` 只在归档新表体系内强制跨冷热唯一性，**写入路径 `append_hot_fact` / `insert_hot_fact_in_tx` 不会去查询旧表 `dbproxy_append_records`**。
- `backfill_legacy_append_records` 是从旧表 `dbproxy_append_records` 到归档表的单向幂等回填。如果切换期间同时对同一业务命名空间混用旧 `CommitRecords`（写 `dbproxy_append_records`）与新 `append_hot_fact`（写 `dbproxy_fact_archive_index`），同一 `(namespace, record_key)` 可能在两张表各存一份。
- **强制运维切换顺序**：
  1. 先对存量 `dbproxy_append_records` 执行 `backfill_legacy_append_records` 完成历史回填；
  2. 在静默旧 `CommitRecords` 写入或完成最后一次增量追平确认（连续回填返回 `0` 新增、`0` 剩余）之后，再将写入流量切换到归档写路径；
  3. 将 `CommitRecords` RPC 直接接入归档热分区表作为后续独立步骤实施（见演进设计 §3.4），当前 `CommitRecords` 仍写入既有 `dbproxy_append_records`。

### 4.2 归档服务端 RPC 与运维 CLI 现状

- 当前五阶段状态机（`open → sealed → copied → verified → detached`）及运维原语均已实现在 `PostgresSnapshotStore` 存储 API 层（[fact_archive.rs](../crates/dbproxy-storage/src/fact_archive.rs)），包含：`open_archive_partition`、`append_hot_fact`、`backfill_legacy_append_records`、`seal_archive_partition`、`export_archive_partition_to_cold`、`verify_cold_archive_partition`、`run_archive_recovery_drill`、`detach_verified_archive_partition`、`load_archived_fact`、`reattach_archive_partition`、`rebuild_archive_index_from_cold_and_hot`、`fact_archive_stats`。
- 摘除热副本（`detach_verified_archive_partition`）在事务内与锁内执行二次冷副本完整性校验，并受迁移 `019` CHECK 约束与 `dbproxy_append_fact_hot_immutable` 触发器（要求会话变量 `dbproxy.fact_archive_controlled_detach = 'on'`、状态为 `verified` 且通过 outbox 发布、对账与恢复演练三项校验）共同保护。
- **尚未开放的入口**：`dbproxy-server` 的网络协议 `RequestEnvelope` 尚未暴露归档 RPC，仓库也尚未提供独立归档运维 CLI；这两项入口已登记为后续里程碑任务，当前只能通过链接 `tiangz-dbproxy-storage` 的受控程序或集成验收套件调用。
