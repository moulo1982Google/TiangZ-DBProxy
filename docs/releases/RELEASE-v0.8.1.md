# v0.8.1

DBProxy 单独发布（GitHub Release，不上架 npm/crates.io）。本版是 `0.8.x` 系列**首个正式发布的 GitHub Release**，替代已推送但未发布 GitHub Release 的标签 `v0.8.0`（`cf03b6e` / `2801ffa`，保留原标签不动、不做任何强推或重打）。

> **相对 `v0.8.0` 的说明**：`v0.8.0` 的 `Rust CI`（含全量 PG/Redis 故障矩阵）与 `security` 工作流全部通过，但 `coverage` 工作流中的真实 PostgreSQL 容量集成测试 `capacity::tests::postgres::postgres_capacity_is_read_only_partition_aware_and_bounded` 暴露了一处遗留硬编码表数断言（`18` vs `28`）。本版仅修复该处及另外两处遗留的 `18 -> 28` 表数 / `15 -> 20` 迁移数测试与示例断言；**服务端、存储引擎、wire 协议格式、协议指纹（`54e917ffb9f69aa27fa9d4eab6ca26ac9518990a55f457e50c8fadfc16b5c5a2`）、Rust 客户端、TypeScript SDK 与数据库迁移（`018`–`020`）相对 `v0.8.0` 无任何运行时行为改动**。完整 `0.8` 特性清单、迁移/回退限制与验收细目见 [RELEASE-v0.8.0.md](RELEASE-v0.8.0.md)。

## 本版修复（相对未发布标签 `v0.8.0`）

- **`crates/dbproxy-storage/src/capacity/tests/postgres.rs:51`**：将 `postgres_capacity_is_read_only_partition_aware_and_bounded` 中遗留的 `assert_eq!(snapshot.tables.len(), 18)` 改为 `assert_eq!(snapshot.tables.len(), TABLES.len())`（对应迁移 `018`–`020` 新增 10 张表后的真实表数 `28`），消除硬编码漂移并修复 `coverage` 工作流真库回归。
- **`crates/dbproxy-storage/examples/check_schema_indexes.rs:10`**：将只读巡检成功提示从 `18 tables and 32 snapshot partitions` 同步为 `28 tables and 32 snapshot partitions`。
- **`crates/dbproxy-server/tests/fault_process.rs:302-303,578`**：将 `#[ignore]` 进程启动结构核对测试中的遗留断言与结果输出从 `15` 条迁移 / `18` 张表主键同步为 `20` 条迁移 / `28` 张表主键。

## `0.8.x` 完整能力与升级/回退摘要（自 `v0.7.8` 起）

详细设计、配置、指标与边界见 [RELEASE-v0.8.0.md](RELEASE-v0.8.0.md)、[网络协议说明](../network-protocol.md)、[迁移 018–020 与回退限制](../migrations-and-downgrade.md) 与 [LeaseAuthority 运维指南](../lease-authority-ops.md)：

1. **生产者幂等回执水位线（`producer_watermark_v1`，迁移 `018`）**：7 类 RPC（oneof `24`–`29`、`36`）、保留前缀 `tz:ps:v1:`、按代持久封口 `dbproxy_producer_sealed_epochs` 与有界保留清理 `P1-N1`（`producer_sealed_epoch_purge.sql`、`storage.producerSealedEpochRetentionSecs` 默认 7 天）、`stream_era` 与 `RotateProducerStreamEra` 回档隔离（`P2-B5` / R2 `P1-1`）。
2. **不可变追加事实冷热归档存储 API（迁移 `019`）**：`PostgresSnapshotStore` 五阶段状态机（`open → sealed → copied → verified → detached`）、跨冷热永久唯一索引、事务内二次冷副本完整性校验（`P2-B8(a)`）、透明冷读与旧表回填（`P2-B8(b)`）；服务端 RPC / 独立 CLI / `CommitRecords` 切换归入后续里程碑（`P2-B1`、`P2-B2`）。
3. **跨机器租约控制面与同事务写入凭证（`lease_fencing_v1`，迁移 `020`）**：6 类租约 RPC（oneof `30`–`35`）、两段式 `pending → active` 租约、受保护写同事务 `LeaseFenceToken` 校验（空列表跳过校验，携带属调用方职责）、只读/失主 fail-closed、era 旋转互斥（`P2-B8(c)`）、独立纯 PostgreSQL 二进制 `tiangz-lease-authority` 及双二进制共用的 `dbproxy_lease_requests` 有界清理（`P1-B1`）。
4. **能力-持久性绑定与向后兼容（`P2-B3`）**：`MemoryBackend` 默认关闭新能力宣告、`postgresRedis` 默认开启并支持配置开关灰度关闭；精确向后兼容含 `v0.7.8` 在内的 8 个历史协议指纹；启动索引校验扩展至 **28 表主键、30 项辅助/唯一索引与 32 快照分区主键**。

### 升级与回退必读提示

- **迁移 `018` 原地更新重置提示**：凡应用过 `v0.8` 发布前旧版 `018_producer_watermarks.sql` 的开发/本机测试库，升级启动前必须清空/重建数据库，否则启动主键与索引校验会明确拒绝启动。
- **迁移 `018`–`020` 无 DOWN 迁移 — 禁止直接降级回 `0.7.x`**：
  1. 迁移 `019` 在 `dbproxy_fact_archive_index(operation_id)` 与 `dbproxy_append_fact_hot_entries(operation_id)` 上声明的外键未带 `ON DELETE`（默认 `NO ACTION`），会阻断 `0.7.x` 退休清理的批量 `DELETE`；
  2. 旧版 `0.7.x` 退休 SQL 缺少 `NOT LIKE 'tz:ps:v1:%'` 排除条件，会按 TTL 删去生产者流 `dbproxy_operation_claims` 占位行并破坏跨种类冲突保护。

## 真实 PostgreSQL 18.6 验收、本地门禁与遗留登记

- **真实 PostgreSQL 18.6 最终代码提交验收**：详见 [v0.8 真实 PostgreSQL 18.6 验收报告](../acceptance/acceptance-v0.8-postgres-20261211.md) — 基于冻结代码提交 `2fc9bad`（`RunId = v08_pg_accept_20261211_final`，本次 `v0.8.1` 仅改动 3 处测试/示例硬编码计数，未改动任何运行时/存储/SQL 实现）完成 **15/15 PASS** 与 `P1-N1`（`producer_sealed_epoch_purge.sql` exit `101`）/`P1-B1`（`lease_request_purge.sql` exit `101`）两项真实 PG 负向 SQL 证伪。
- **本地全量门禁与远端 CI**：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --locked -j 2 -- -D warnings`、`cargo test --workspace --locked -j 2`、`cargo build --bins --locked -j 2`、`npm run build:typescript`、`npm run test:typescript`、`cargo audit`、`npm audit --audit-level=high`、`npm run verify:doc-links`、`git diff --check` 以及远端 `Rust CI`、`security`、`coverage`（含 `capacity::tests::postgres` 与全部真库回归）全部通过。
- **非阻断后续项与如实流程登记**：5 项非阻断复评改进项（`P2-N2`–`P2-N6`）、4 项后续里程碑范围（`P2-B1`、`P2-B2`、`P2-B6`、`P2-B7`）以及如实模型/评审来源登记（第 1 轮独立高风险复评 `Claude Fable 5.1`、`64bba09` 自报 `Gemini 4 Neon (XHigh)` / `Gemini 4 Carbon (High)` 无法仅凭 git 元数据外部核验且 `XHigh` 与 2026-12-01 起规则冲突）详见 [RELEASE-v0.8.0.md](RELEASE-v0.8.0.md#遗留与后续非阻断项与如实流程登记) 与 [迁移 018–020 与回退限制](../migrations-and-downgrade.md#5-遗留与后续v08-复评登记不阻断合入)。
