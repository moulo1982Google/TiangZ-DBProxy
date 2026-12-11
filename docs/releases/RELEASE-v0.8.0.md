# v0.8.0

DBProxy 单独发布（GitHub Release，不上架 npm/crates.io）。之前的标签与附件保持不变。本版是 `v0.8` 演进线的首个正式版本，引入数据库迁移 `018`–`020`（无 DOWN 迁移）、协议 v2 二十七类 RPC 与能力协商（向后精确兼容含 `v0.7.8` 在内的 8 个历史旧指纹）、生产者幂等回执水位线、不可变追加事实冷热归档存储 API、跨机器租约控制面与同事务写入凭证校验、独立纯 PostgreSQL 二进制 `tiangz-lease-authority`，以及能力-持久性绑定开关。

## 核心能力与变更

### 1. 生产者幂等回执水位线（`producer_watermark_v1`，迁移 `018`）

- **协议与双端 SDK**：新增七类 RPC（`dbproxy.proto` oneof `24`–`29`、`36`）：`OpenProducerStream`、`WriteProducerMultiTransaction`、`GetProducerStreamResult`、`SkipProducerStreamSeq`、`AdvanceProducerWatermark`、`SealProducerEpoch`、`RotateProducerStreamEra`，以及错误码 `PRODUCER_FENCED`（`2008`）、`PRODUCER_WATERMARK_CONFLICT`（`2009`）、`PRODUCER_WINDOW_EXCEEDED`（`2010`）。Rust 客户端与 TypeScript SDK（`@tiangz/dbproxy-sdk`）同步覆盖。
- **确定性水位线与保留前缀**：操作号统一使用保留前缀 `tz:ps:v1:`（旧多记录入口拒绝该前缀）；生产者流回执保存在独立分表 `dbproxy_producer_results`，与旧 `LoadMultiTransaction` 不互查。连续前缀终结后经 CAS 推进 `retired_through`，由后台维护连接（`producer_result_purge.sql`）按批清理合格回执；关闭 `storage.producerWatermarkPurgeEnabled` 仅停止物理删除，绝不停止对已退休/已封代次的 `OPERATION_EXPIRED`（`2007`）拒绝。
- **按代封口持久化与有界保留清理（`P2-B4` / `P1-N1`）**：
  - `dbproxy_producer_sealed_epochs` 按 `(tenant_id, producer_id, epoch)` 持久化每代 `last_seq` 与 `sealed_at`，新增索引 `dbproxy_producer_sealed_epochs_purge_scan (sealed_at, tenant_id, producer_id, epoch)` 并纳入启动索引校验。
  - 新增 `producer_sealed_epoch_purge.sql`，在 `run_producer_result_purge_worker` 同一维护连接周期内紧随结果清理执行（`FOR UPDATE SKIP LOCKED`，`statement_timeout='5s'`、`lock_timeout='100ms'`），仅在 `sealed_at < cutoff` 且该代次已无 `dbproxy_producer_results` 残留行时按批删除。
  - 新增配置 `storage.producerSealedEpochRetentionSecs`（默认 `604800` 秒 / 7 天，范围 `3600..=315360000`）与指标 `dbproxy_producer_sealed_epoch_purge_{batches,deleted,failures}_total`，对齐 `MemoryBackend` 与 `capacity.rs`。
  - 保留 `dbproxy_producer_streams.(sealed_max_epoch, sealed_last_seq)` 快路径：最新已封代次重封同 `last_seq` 幂等成功、异 `last_seq` 返回 `PRODUCER_WATERMARK_CONFLICT`（`2009`）；已被清理的更早历史代次（`< sealed_max_epoch`）重封确定返回 `OPERATION_EXPIRED`（`2007`）。
- **数据库回档隔离 `stream_era`（`P2-B5` / R2 `P1-1`）**：新增 `dbproxy_producer_authorities.stream_era` 与 `RotateProducerStreamEra` RPC。`open_producer_stream` 在任何 `INSERT` 或状态变更前强制校验 `request.stream_era.unwrap_or(1) == authority_stream_era`，`stream_era >= 2` 后旧写入方无论重开既有活跃/已封流还是创建新流、无论省略还是携带旧 `stream_era` 均被确定拒绝。

### 2. 不可变追加事实冷热归档存储 API（迁移 `019`）

- **跨冷热永久唯一索引与五阶段状态机**：在 `PostgresSnapshotStore` 存储 API 层（`crates/dbproxy-storage/src/fact_archive.rs`）落地 `dbproxy_fact_archive_partitions`、`dbproxy_fact_archive_index` 与 `dbproxy_append_fact_hot_entries`，提供五阶段冷热状态机（`open → sealed → copied → verified → detached`）、透明冷读 `load_archived_fact`、`reattach_archive_partition`、`rebuild_archive_index_from_cold_and_hot` 与旧表 `dbproxy_append_records` 单向幂等回填 `backfill_legacy_append_records`（含 `P2-B8(b)` 并发交错写入回填验证）。
- **受控摘除与二次校验（`P2-B8(a)`）**：热副本摘除 `detach_verified_archive_partition` 在事务内与锁内执行二次冷副本完整性校验，并受迁移 `019` 不可变/受控摘除触发器（要求会话变量 `dbproxy.fact_archive_controlled_detach = 'on'`、分区状态为 `verified` 且通过 outbox/对账/恢复演练三项校验）保护。
- **范围边界**：当前归档能力位于存储 API 层；服务端网络协议 RPC、独立运维 CLI 以及将 `CommitRecords` 切换至归档表归入后续里程碑（`P2-B1`、`P2-B2`）。切流必须遵循“先回填历史 → 静默旧写并增量追平至 0 剩余 → 再切写路径”的顺序，见 [迁移 018–020 与回退限制](../migrations-and-downgrade.md#4-不可变事实归档的切换顺序与演进状态)。

### 3. 跨机器租约控制面与同事务写入凭证校验（`lease_fencing_v1`，迁移 `020`）

- **协议、状态机与同事务 fencing**：新增六类租约控制面 RPC（oneof `30`–`35`）：`AcquireLease`、`ActivateLease`、`RenewLease`、`ReleaseLease`、`GetLease`、`RotateLeaseAuthorityEra`，以及错误码 `LEASE_FENCED`（`2011`）、`LEASE_CONFLICT`（`2012`）、`LEASE_AUTHORITY_UNAVAILABLE`（`3002`）。支持两段式 `pending → active` 租约、单调不归零资源 `epoch`、只读/备库/`writable = false` 时 fail-closed、era 旋转与在途受保护写互斥（`P2-B8(c)`）。
- **受保护写同事务凭证校验**：`SaveSnapshot`、`SaveMultiSnapshot`、`ApplyTransaction`、`ApplyMultiTransaction`、`CommitRecords`、`WriteProducerMultiTransaction` 支持携带最多 32 个 `LeaseFenceToken` 在同事务内校验有效性与租约接管互斥。**携带 `lease_fences` 属于调用方职责，空列表会跳过租约校验。**
- **独立纯 PostgreSQL 二进制 `tiangz-lease-authority`**：新增 `crates/dbproxy-server/src/bin/tiangz_lease_authority.rs`（`DbProxyServiceMode::LeaseAuthorityOnly`），仅宣告 `lease_fencing_v1` 并拒绝全部数据面与生产者水位线 RPC（返回 `UNSUPPORTED_CAPABILITY` `1004`），部署与故障恢复见 [LeaseAuthority 运维指南](../lease-authority-ops.md)。
- **`dbproxy_lease_requests` 有界保留清理（`P1-B1`）**：`tiangz-dbproxy-server` 与 `tiangz-lease-authority` 共用后台维护清理任务 `run_lease_request_purge_worker`（`lease_request_purge.sql`，独立维护连接、`FOR UPDATE SKIP LOCKED`、`statement_timeout='5s'`、`lock_timeout='100ms'`），新增配置 `storage.leaseRequestPurgeEnabled`（默认 `true`）、`storage.leaseRequestRetentionSecs`（默认 `86400` 秒）、`storage.leaseRequestPurgeBatchSize`（默认 `500`）、`storage.leaseRequestPurgeIntervalSecs`（默认 `30`）与独立二进制同名 CLI 参数，暴露 `dbproxy_lease_request_purge_{batches,deleted,failures}_total` 指标。

### 4. 能力-持久性绑定、Postgres 开关与结构校验（`P2-B3`）

- **能力声明绑定存储持久性**：`MemoryBackend`（`storage.backend: "memory"`）默认关闭 `producerWatermarkEnabled` 与 `leaseFencingEnabled`（均为 `false`），防止非持久后端向客户端误报耐久能力；`postgresRedis` 默认开启并支持通过配置开关在应用迁移后、业务切流前显式关闭。
- **握手能力协商**：`ClientHello` / `ServerHello` 新增 `capabilities` 与 `required_capabilities`，缺少必需能力时在握手期返回 `UNSUPPORTED_CAPABILITY`（`1004`）。新协议指纹为 `54e917ffb9f69aa27fa9d4eab6ca26ac9518990a55f457e50c8fadfc16b5c5a2`，服务端继续精确接受含 `v0.7.8`（`PRE_PRODUCER_WATERMARK_PROTOCOL_FINGERPRINT_V2`）在内的 8 个历史兼容指纹，旧客户端不声明新能力时行为保持兼容。
- **全库索引校验扩展**：启动校验与只读巡检 `check_schema_indexes` 现核对 **28 张表主键、30 项辅助/唯一索引与 32 个快照分区主键**。
- **依赖变更**：相对 `v0.7.8` 无新增外部 Rust crate 或 npm 依赖变更（`tiangz-dbproxy-core` 复用既有 workspace `sha2 0.10.9`）。

## 迁移、升级注意与不可逆回退限制

> **⚠️ 迁移 `018` 原地更新重置提示（开发 / 本地数据库必读）**
> `v0.8.0` 正式发布前曾对 `crates/dbproxy-storage/migrations/018_producer_watermarks.sql` 做过原地补充（新增 `dbproxy_producer_authorities`、`dbproxy_producer_sealed_epochs` 表及 `dbproxy_producer_sealed_epochs_purge_scan` 索引）。由于已登记的 `version = 18` 不会重跑，**任何已经应用过发布前旧版 `018_producer_watermarks.sql` 的开发库或本地测试库，在升级启动 `v0.8.0` 前必须先清空/重建数据库**；否则启动时的主键与索引契约校验（`schema_indexes::validate`）会明确拒绝启动。

> **⚠️ 迁移 `018`–`020` 无 DOWN 迁移 — 禁止直接降级回 `0.7.x`（两条已核实破坏路径）**
> DBProxy 仅支持单向迁移，**不提供 DOWN 迁移**。一旦数据库执行迁移 `018`–`020` 并写入相关表数据，**禁止将服务端直接降级回 `0.7.x` 二进制**。除旧版无法识别新协议与水位线外，代码已核实两条确定性破坏陷阱（详见 [迁移 018–020 与回退限制](../migrations-and-downgrade.md#2-已核实的回退限制禁止直接降级回-07x)）：
>
> 1. **迁移 `019` 外键阻断 `0.7.x` 退休批量 `DELETE`**：`019_immutable_fact_archive.sql` 在 `dbproxy_fact_archive_index(operation_id)` 与 `dbproxy_append_fact_hot_entries(operation_id)` 上声明了 `REFERENCES dbproxy_operation_claims(operation_id)` 外键且**未带 `ON DELETE` 子句**（默认 `NO ACTION`）。旧版 `0.7.x` 的退休与清理 SQL 缺少 `NOT EXISTS (... dbproxy_fact_archive_index ...)` 排除条件，只要清理批次命中任意已归档 `operation_id`，整批 `DELETE` 即触发外键违例并持续阻塞多记录事务回执退休。
> 2. **旧版 `0.7.x` 退休 SQL 缺少 `NOT LIKE 'tz:ps:v1:%'` 排除条件**：旧版后台任务会按时间 TTL 退休并删除生产者流映射到 `dbproxy_operation_claims` 的 `tz:ps:v1:*` 行，破坏全局 `claim_operation` 提供的同 `operation_id` 跨事务种类冲突保护。
>
> 上线前必须保留可回放的 PostgreSQL 完整备份；若需在业务未切流前控制风险，可先保持 `producerWatermarkEnabled: false` / `leaseFencingEnabled: false`。一旦产生新表数据，仅允许向前修复（roll-forward）或通过备份回档 + 隔离旧写入方 + `RotateLeaseAuthorityEra` / `RotateProducerStreamEra` 恢复。

## 真实 PostgreSQL 18.6 最终提交验收与验证记录

### 真实 PostgreSQL 18.6 集成验收（冻结提交 `2fc9bad`）

- **完整报告**：[v0.8 真实 PostgreSQL 18.6 验收报告](../acceptance/acceptance-v0.8-postgres-20261211.md)
- **冻结代码提交**：`2fc9bad6529c18bbbda1a9ca1f60ce80d53deb6d`（`2fc9bad`，`git archive --format=tar.gz` 归档 SHA-256 `e1b3709c3e0683d17e05814aef1034793c9790fff9abac8df9583ccb35a79a8f`，0 未提交改动）
- **RunId**：`v08_pg_accept_20261211_final`（隔离一次性 `postgres:18.6-bookworm` + `rust:1.91-bookworm` 容器，逐套件/逐用例独立空库）
- **全量集成用例结果**：**15/15 PASS**（0 failed，0 skipped）：
  - `producer_watermark`：5/5 PASS（含 `P1-N1`、`P2-B4`、`P2-B5` / R2 `P1-1`、`P2-B8(d)` 及基线回归）
  - `lease_authority`：4/4 PASS（含 `P1-B1`、`P2-B8(c)` 及租约/同事务 fencing 回归）
  - `fact_archive`：3/3 PASS（独立空库逐项执行，含五阶段摘除/冷读/重建、`P2-B8(a)` 冷副本中途篡改拦截、`P2-B8(b)` 并发交错回填）
  - `schema_indexes`：3/3 PASS（含 28 表主键、30 项辅助/唯一索引与 32 快照分区主键校验及十万行查询计划审计）
- **两项真实 PostgreSQL 负向 SQL 证伪（撤掉清理 SQL 必转 RED）**：
  - `P1-N1`（`producer_sealed_epoch_purge.sql` 替换为无副作用 `0::BIGINT`、独立库 `db_red_sealed_final`）：`postgres_producer_sealed_epoch_retention_purge_and_ancient_seal_expiry` 失败，**退出码 `101`**（`assertion left == right failed: left: 0, right: 1`）。
  - `P1-B1`（`lease_request_purge.sql` 替换为无副作用 `0::BIGINT`、独立库 `db_red_lease_final`）：`postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh` 失败，**退出码 `101`**（`assertion left == right failed: left: 0, right: 2`）。

### 发布前本地全量门禁与远端 CI

- **本地门禁（Windows，`-j 2` 串行）**：
  - `cargo fmt --all -- --check`：PASS
  - `cargo clippy --workspace --all-targets --locked -j 2 -- -D warnings`：PASS（0 warnings）
  - `cargo test --workspace --locked -j 2`：PASS（**414 passed / 0 failed / 138 ignored**）
  - `cargo build --bins --locked -j 2`：PASS
  - `npm run build:typescript` & `npm run test:typescript`：PASS（**41 passed / 0 failed / 0 skipped**）
  - `cargo audit`：PASS（0 vulnerabilities；6 条允许的 unmaintained/yanked 警告）
  - `npm audit --audit-level=high`：PASS（0 vulnerabilities）
  - `npm run verify:doc-links`：PASS（**130** 个 Markdown 文件，0 个失效或非法链接）
  - `git diff --check`：PASS
- **远端 CI**：以 GitHub Actions `Rust CI`、`coverage`、`security` 全量绿灯为发版前提，运行 ID 登记在发布附件 `suite-release-manifest.json` 中。

## 遗留与后续（非阻断项与如实流程登记）

### 非阻断后续改进项（`P2-N2`–`P2-N6`）与未纳入本版范围项

以下 5 项为 `v0.8` 复评登记的非阻断改进项（完整说明见 [遗留与后续](../migrations-and-downgrade.md#5-遗留与后续v08-复评登记不阻断合入)）：

1. **`P2-N2` — `leaseRequestRetentionSecs` 下限为 `1s`**：`storage.leaseRequestRetentionSecs` 与 `--lease-request-retention-secs` 尚未增加 `>= 3600s`（`MAX_LEASE_TTL_MS`）硬护栏；当前依赖默认值 `86400s` 与运维规范，后续可抬升下限或增加启动告警。
2. **`P2-N3` — 清理截止点与写入时间时钟源分属进程与数据库**：`dbproxy_lease_requests` 与 `dbproxy_producer_sealed_epochs` 清理按进程 `SystemTime::now() - retention` 计算截止点，与 PostgreSQL `clock_timestamp()` 写入的时间列比较；当前依赖主机 NTP 同步与宽裕保留期，后续可评估改为数据库侧时间差计算。
3. **`P2-N4` — 租约权威后端 `supports_lease_fencing()` 硬编码返回 `true`**：`tiangz-lease-authority --memory` 虽无持久化仍宣告 `lease_fencing_v1`（已在运维手册明示 `--memory` 严禁生产使用），后续可补充启动告警或能力开关。
4. **`P2-N5` — `ProducerStreamEraStale` 与 `ProducerOwnerEpochStale` 共用 `ErrorCode::ProducerFenced`（`2008`）**：两者当前均触发安全停写与重开流，仅在错误消息上区分，后续协议演进可拆分独立错误码。
5. **`P2-N6` — 归档摘除事务内冷存校验与 PG `COMMIT` 间的外部残窗**：外部对象/文件冷存不在 PostgreSQL 事务域内，生产冷存须开启对象不可变（WORM / Object Lock / 只读保护）并保留可随时 `reattach_archive_partition` 的独立冷副本。

此外，以下四项明确不在 `v0.8.0` 范围、归入后续里程碑：`P2-B1`（`CommitRecords` 从 `dbproxy_append_records` 切换至归档表）、`P2-B2`（归档服务端 RPC 与独立运维 CLI）、`P2-B6`（`LoadMultiTransaction` 跨查生产者流回执）、`P2-B7`（业务调用方接入 `lease_fences`）。

### 流程与模型归属如实登记（Honest Process Registration）

- **第 1 轮独立高风险只读复评**：由 `Claude Fable 5.1`（`gds-reviewer-critical`，high 档，独立只读上下文）对 `64bba09` 执行，给出“修复 `P1-N1` 后可合并”结论；`P1-N1` 已在 `2fc9bad` 完整落地并复测通过。
- **早期 Wave R1-B 自报模型说明**：`64bba09` 阶段自报的实现与冷审模型分别为 `Gemini 4 Neon (XHigh)` 与 `Gemini 4 Carbon (High)`。该自报身份无法仅凭 git 元数据外部核验，且自报强度 `XHigh` 与项目 2026-12-01 起取消 `xhigh` 档位的规则存在冲突；本发布说明按事实如实登记，不将其表述为“已外部核验的异模型证明”。
- **最终冻结提交独立复验**：`2fc9bad` 的全部 15/15 真实 PostgreSQL 18.6 集成测试与两项负向 SQL 证伪均基于 `git archive` 逐字节导出独立重跑完成。
