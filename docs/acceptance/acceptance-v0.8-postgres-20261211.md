# v0.8 真实 PostgreSQL 18.6 验收报告（2026-12-11）

## 1. 验收身份与模型归属

- **日期**：`2026-12-11`
- **基线提交**：`35e9055`（`main`）+ Wave R1-B 工作区改动（未提交，供冷复审）
- **RunId**：`v08_pg_accept_20261211_r1b`（全量 4 套件 + 负向证伪） / `v08_pg_accept_20261211_r1b_r2`（R2 `P1-1` 修复后 `producer_watermark` 4/4 全量复测）
- **覆盖范围**：Wave R1-B 全部代码修复项（`P1-B1`、`P2-B3`、`P2-B4`、`P2-B5` 含 R2 `P1-1` `open_producer_stream` 绕过修补、`P2-B8`）与真实 PostgreSQL 18.6 集成验收（`P1-B2`）。
- **明确不在本轮代码范围**：`P2-B1`（旧 `dbproxy_append_records` / `CommitRecords` 切换）、`P2-B2`（归档服务端 RPC / CLI）、`P2-B6`（`LoadMultiTransaction` 跨查询）、`P2-B7`（调用方 `lease_fences` 接入）。
- **模型归属（Model Provenance）**：
  - 复审问题清单：`Claude Fable 5.1 (High)`
  - Wave R1-B 代码实现、R2 `P1-1`/`P2-1` 修复与真实 PostgreSQL 18.6 验收执行：`Gemini 4 Neon (XHigh)`
  - 冷复审（R1 驳回 1 P1 + 1 P2，待 R2 复审）：`Gemini 4 Carbon (High)`

## 2. 共享测试主机环境与资源隔离

本次真实数据库验收在共享 Linux 测试主机上以完全隔离的一次性容器与一次性网络执行，未触碰任何既有服务、容器或数据库：

- **PostgreSQL 镜像与版本**：`postgres:18.6-bookworm`
  - `SELECT version();`：`PostgreSQL 18.6 (Debian 18.6-1.pgdg12+2) on x86_64-pc-linux-gnu, compiled by gcc (Debian 12.2.0-14+deb12u1) 12.2.0, 64-bit`
- **PostgreSQL 容器资源上限**：`--cpuset-cpus 14-17,42-45 --cpus 4 --memory 8g`（NUMA 节点 1，`-c max_connections=150 -c shared_buffers=512MB`）
- **测试工作台容器资源上限**：`--cpuset-cpus 20-27,48-55 --memory 16g`（镜像 `rust:1.91-bookworm`，`rustc 1.91.1 (ed61e7d7e 2025-11-07)`）
- **执行期宿主并发负载观测**：
  - R1 全量（`v08_pg_accept_20261211_r1b`）：`uptime` `up 15 days, 10:56, 0 users, load average: 3.01, 2.35, 2.03`；内存 `94 GiB total / 23 GiB used / 34 GiB free / 36 GiB buff/cache / 69 GiB available`（Swap `8.0 GiB total / 3.8 GiB used`）
  - R2 复测（`v08_pg_accept_20261211_r1b_r2`）：`uptime` `up 15 days, 11:24, 0 users, load average: 1.54, 1.69, 1.81`；内存 `94 GiB total / 23 GiB used / 35 GiB free / 35 GiB buff/cache / 69 GiB available`（Swap `8.0 GiB total / 3.8 GiB used`）
  - 宿主机并发容器：既有共享业务容器 `36` 个（两轮测试运行期间叠加一次性 PG 容器总计 `37` 个；两轮验收结束后均已清理全部一次性容器、一次性网络与临时源码目录，确认零残留，既有 `36` 个容器保持原状）
- **独立一次性测试库**：每个套件或需独立空库状态校验的测试均使用独立空库（`db_pw_r1b_r2`、`db_la_r1b`、`db_fa_e2e_r1b`、`db_fa_tamper_r1b`、`db_fa_backfill_r1b`、`db_si_r1b`、`db_red_r1b`、`db_red_noop_r1b`），并以 `--test-threads=1` 串行执行各套件内用例，避免跨用例全局表统计干扰。

## 3. 真实 PostgreSQL 18.6 执行命令与结果总览

### 3.1 执行命令

在工作台容器内先预编译全部 4 个存储集成测试目标，再枚举各目标下全部 `#[ignore]` 用例（R1 清单 13 项，R2 在 `producer_watermark` 新增 1 项回退绕过回归后共 14 项，无遗漏），随后逐库串行执行：

```bash
# 预编译与清单核对
cargo test -p tiangz-dbproxy-storage --no-run \
  --test producer_watermark --test lease_authority --test fact_archive --test schema_indexes -j 4
for t in producer_watermark lease_authority fact_archive schema_indexes; do
  cargo test -p tiangz-dbproxy-storage --test "${t}" -- --ignored --list
done

# 统一环境变量（<pg-container> 为一次性隔离 PG 容器名，<db> 为各套件独立空库名）
# DBPROXY_TEST_POSTGRES_URL=postgres://dbproxy:<ephemeral>@<pg-container>:5432/<db>
# DBPROXY_POSTGRES_URL=postgres://dbproxy:<ephemeral>@<pg-container>:5432/<db>
# DBPROXY_TEST_ALLOW_SCHEMA_MIGRATION=1

cargo test -p tiangz-dbproxy-storage --test producer_watermark -- --ignored --test-threads=1 --nocapture
cargo test -p tiangz-dbproxy-storage --test lease_authority    -- --ignored --test-threads=1 --nocapture
cargo test -p tiangz-dbproxy-storage --test fact_archive       -- --ignored --exact --test-threads=1 --nocapture \
  postgres_immutable_fact_archive_triggers_five_stage_detach_cold_read_and_rebuild
cargo test -p tiangz-dbproxy-storage --test fact_archive       -- --ignored --exact --test-threads=1 --nocapture \
  postgres_detach_rejects_cold_copy_tampered_between_probe_and_commit
cargo test -p tiangz-dbproxy-storage --test fact_archive       -- --ignored --exact --test-threads=1 --nocapture \
  postgres_backfill_legacy_append_records_interleaved_with_concurrent_commit_records
cargo test -p tiangz-dbproxy-storage --test schema_indexes     -- --ignored --test-threads=1 --nocapture
```

> 说明：首次并行运行 `producer_watermark`（未指定 `--test-threads=1`）时，实测暴露 `postgres_multi_epoch_sealed_last_seq_and_stream_era_rollback_isolation` 结束后未排空已封代次的 10 条退休回执，与同库并行的 `postgres_producer_watermark_lifecycle_ttl_exclusion_and_bounded_purge` 全局 `purgeable_results == 3` 断言叠加为 `13`。已补充排空断言（`assert_eq!(drained, 10)`）并以 `--test-threads=1` 复跑，全部一次通过。`fact_archive` 中 3 项 PG 用例因不可变触发器禁止清理已创建分区且 `rebuild_archive_index_from_cold_and_hot` 会审计库内全部已验证分区，故按用例级独立空库逐项执行，确保 3/3 真实执行。

### 3.2 真实 PostgreSQL 18.6 逐用例结果（14/14 全部通过，0 失败，0 跳过）

| 套件 | 独立测试库 | 用例名 | 关联修复项 | 执行状态 | 套件耗时 |
|---|---|---|---|---|---|
| `producer_watermark` | `db_pw_r1b_r2` | `postgres_concurrent_purge_retired_producer_results_and_seal_producer_epoch` | `P2-B8(d)` | PASS | 3.60s（4 passed, 0 failed，R2 复测） |
| `producer_watermark` | `db_pw_r1b_r2` | `postgres_multi_epoch_sealed_last_seq_and_stream_era_rollback_isolation` | `P2-B4` / `P2-B5` | PASS | 同上 |
| `producer_watermark` | `db_pw_r1b_r2` | `postgres_open_producer_stream_rejects_omitted_stream_era_after_rotation_bypasses` | `P2-B5` / R2 `P1-1` | PASS | 同上 |
| `producer_watermark` | `db_pw_r1b_r2` | `postgres_producer_watermark_lifecycle_ttl_exclusion_and_bounded_purge` | 基线回归 | PASS | 同上 |
| `lease_authority` | `db_la_r1b` | `postgres_lease_lifecycle_idempotency_and_monotonic_epoch` | 基线回归 | PASS | 3.66s（4 passed, 0 failed） |
| `lease_authority` | `db_la_r1b` | `postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh` | `P1-B1` | PASS | 同上 |
| `lease_authority` | `db_la_r1b` | `postgres_rotate_lease_authority_era_mutual_exclusion_with_inflight_fenced_writes` | `P2-B8(c)` | PASS | 同上 |
| `lease_authority` | `db_la_r1b` | `postgres_same_transaction_fencing_reverse_order_concurrency_and_era_rotation` | 基线回归 | PASS | 同上 |
| `fact_archive` | `db_fa_e2e_r1b` | `postgres_immutable_fact_archive_triggers_five_stage_detach_cold_read_and_rebuild` | 基线回归 | PASS | 0.77s（1 passed, 0 failed） |
| `fact_archive` | `db_fa_tamper_r1b` | `postgres_detach_rejects_cold_copy_tampered_between_probe_and_commit` | `P2-B8(a)` | PASS | 0.72s（1 passed, 0 failed） |
| `fact_archive` | `db_fa_backfill_r1b` | `postgres_backfill_legacy_append_records_interleaved_with_concurrent_commit_records` | `P2-B8(b)` | PASS | 1.26s（1 passed, 0 failed） |
| `schema_indexes` | `db_si_r1b` | `history_heavy_queries_use_bounded_index_access_and_preserve_stats` | 索引审计 | PASS | 13.74s（3 passed, 0 failed） |
| `schema_indexes` | `db_si_r1b` | `initialization_and_drift_checks_cover_primary_secondary_and_partition_indexes` | 018/019/020 索引契约 | PASS | 同上 |
| `schema_indexes` | `db_si_r1b` | `invalid_concurrent_index_is_rejected_and_can_be_repaired` | 并发建索引恢复 | PASS | 同上 |

**合计**：真实 PostgreSQL 18.6 共执行 **14** 项集成用例，**14 passed / 0 failed / 0 skipped**（无任何 `0 passed` 误判）。

关键验证观测：
- `P2-B5` / R2 `P1-1` 在真实 PostgreSQL 18.6（`db_pw_r1b_r2`）上实测确认：权威代次旋转 `1 -> 2` 后，(a) 旧写入方以更高 `owner_epoch = 2` 且省略 `stream_era: None` 重开既有活跃流与已封存流均确定返回 `ProducerStreamEraStale { expected: 1, actual: 2 }`，且直查 `dbproxy_producer_streams` 证实两行 `(stream_era, owner_epoch, active_epoch, retired_through)` 原封不动；(b) 备份中不存在的新流以 `stream_era: None` 或 `Some(1)` 打开均确定返回 `ProducerStreamEraStale`，且直查 `dbproxy_producer_streams` 证实插入行数为 `0`；仅在显式携带 `stream_era: Some(2)` 后解锁旧流或创建新流成功。
- `schema_indexes` 验证了 018 新增表 `dbproxy_producer_authorities` 与 `dbproxy_producer_sealed_epochs`、019 冷热归档表与触发器、020 租约权威表及 `dbproxy_lease_requests_created_at` 索引全部通过启动索引契约检查，10 万行历史数据 `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` 审计保持全索引扫描（ledger `0.037ms` vs 无索引 `16.539ms`、outbox `0.034ms` vs `14.569ms`、stats `0.079ms` vs `22.040ms`）。
- `P2-B8(c)` 在真实 PostgreSQL 18.6 上完成两阶段实测：显式持有 `dbproxy_lease_authorities FOR SHARE` 时阻塞 `rotate_lease_authority_era`，显式持有 `FOR UPDATE` 时阻塞受保护写（提交后确定返回 `LeaseFenced`）；8 路并发写入连接 + 并发 `rotate_lease_authority_era` 竞态风暴零死锁且旋转返回后旧 era 写成功数为 0。
- `P2-B8(d)` 在真实 PostgreSQL 18.6 上连续 3 代并发执行 `purge_retired_producer_results` 与 `seal_producer_epoch`，15 秒超时护栏内零死锁，最终 `dbproxy_producer_results` 清零且 3 条 `dbproxy_producer_sealed_epochs` 封口记录完整。
- `P2-B8(a)` 在真实 PostgreSQL 18.6 上注入探针后至事务内二次校验前的冷文件删除与篡改，两次摘除均被 `FactArchiveIntegrityError` 拦截回滚，3 条热事实与 `verified` 状态完好。
- `P2-B8(b)` 在真实 PostgreSQL 18.6 上 4 路并发 `CommitRecords` 与 6 轮交错 `backfill_legacy_append_records` 零死锁完成，追平后空跑返回 `0/0`，`dbproxy_append_records`、`dbproxy_fact_archive_index`、`dbproxy_append_fact_hot_entries` 42 条逐行核对 0 差异。

## 4. P1-B1 负向证伪证明（禁用清理 SQL 必转 RED）

为证明 `P1-B1` 的 `dbproxy_lease_requests` 有界保留清理测试具备真实检出能力，在一次性工作台副本中临时将 `crates/dbproxy-storage/src/lease_request_purge.sql` 替换为语义空操作（合法双参数 SQL，始终返回 `0::BIGINT`、不删除任何行）：

```sql
SELECT CASE WHEN $1::BIGINT IS NOT NULL AND $2::BIGINT IS NOT NULL THEN 0::BIGINT ELSE 0::BIGINT END;
```

在全新隔离库 `db_red_noop_r1b` 上重新编译并执行：

```bash
cargo test -p tiangz-dbproxy-storage --test lease_authority -- \
  --ignored --exact --test-threads=1 \
  postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh
```

实际输出（退出码 `101`）：

```text
running 1 test
test postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh ... FAILED

thread 'postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh' panicked at crates/dbproxy-storage/tests/lease_authority.rs:537:5:
assertion `left == right` failed: first bounded purge batch must delete 2 aged rows
  left: 0
 right: 2

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 3 filtered out; finished in 0.66s
```

同时另行测试将 `lease_request_purge.sql` 替换为无参数 `SELECT 0::BIGINT;` 同样失败退出（退出码 `101`，`Postgres(Error { kind: Parameters(2, 0), cause: None })`）。随后立即恢复原始 `lease_request_purge.sql` 并销毁一次性容器与临时构建目录。

## 5. 本地全量回归验证汇总

最终全部改动定稿后，按顺序执行完整本地验证门禁：

| 命令 | 结果 | 计数与备注 |
|---|---|---|
| `cargo fmt --all -- --check` | PASS | 退出码 `0` |
| `cargo clippy --workspace --all-targets -j 2 -- -D warnings` | PASS | 退出码 `0`，0 warnings |
| `cargo test --workspace -j 2` | PASS | 退出码 `0`；**62** 个测试目标，**410 passed / 0 failed / 137 ignored**（含 `P1-B1` 内存后端/SQL 契约/后台 worker 测试、`P2-B3` 默认禁用与显式开关测试、`P2-B4` 多代封口与冲突测试、`P2-B5` `stream_era` 回退隔离与 R2 `P1-1` 双绕过回归测试、`P2-B8(a)` 内存摘除中途篡改测试） |
| `cargo build --bins -j 2 && npm run test:typescript` | PASS | 退出码 `0`；**41 passed / 0 failed / 0 skipped**（含针对最新编译 `tiangz-dbproxy-server` 与 `tiangz-lease-authority` 的真实 TCP 端到端回归，覆盖 `streamEra`、`RotateProducerStreamEra`、R2 `P1-1` 高 `ownerEpoch` 与新流省略 `streamEra` 隔离及兼容协议指纹锁定） |
| `git diff --check` | PASS | 退出码 `0` |

## 6. Wave R1-B 修复项落地摘要

1. **P1-B1（`dbproxy_lease_requests` 有界保留清理）**：新增 `crates/dbproxy-storage/src/lease_request_purge.sql`（按 `created_at < cutoff` + `FOR UPDATE SKIP LOCKED LIMIT $2` 使用独立维护连接分批删除）；在 `PostgresSnapshotStore`、`MemoryBackend`、`StorageBackend`、`PostgresLeaseAuthorityBackend`、`MemoryLeaseAuthorityBackend` 实现 `purge_expired_lease_requests`；在 `config.rs` / `configs/dbproxy.schema.json` 新增 `leaseRequestPurgeEnabled`、`leaseRequestRetentionSecs`（默认 86400）、`leaseRequestPurgeBatchSize`（默认 500）、`leaseRequestPurgeIntervalSecs`（默认 30）；在 `dbproxy-server` 与独立 `tiangz_lease_authority` 进程同时拉起后台清理 worker 与 Prometheus 指标。
2. **P2-B3（能力声明绑定存储持久性 + Postgres 能力开关）**：`MemoryBackend` 默认关闭 `producer_watermark_enabled` 与 `lease_fencing_enabled`（仅显式 builder 或配置开启时广告），避免非持久内存后端错误声明持久能力；`config.rs` / `configs/dbproxy.schema.json` 新增 `producerWatermarkEnabled` 与 `leaseFencingEnabled`（`postgresRedis` 默认 `true`，`memory` 默认 `false`），支持 Postgres 运维在应用 018–020 迁移后按需关闭任一能力。
3. **P2-B4（按代持久保存 `sealed_last_seq`）**：在 `018_producer_watermarks.sql` 新增 `dbproxy_producer_sealed_epochs (tenant_id, producer_id, epoch, owner_epoch, last_seq, sealed_at, PRIMARY KEY (tenant_id, producer_id, epoch))`（同步接入 `schema_indexes.rs`、`capacity.rs` 及 `MemoryBackend` 镜像）；保留 `dbproxy_producer_streams` 的 `sealed_max_epoch`/`sealed_last_seq` 快路径；重复封存早期已封代次时同 `last_seq` 幂等成功，不同 `last_seq` 返回确定性 `ProducerSealedEpochConflict`。
4. **P2-B5（生产者流数据库回退隔离 `stream_era`）**：在 `018_producer_watermarks.sql` 新增 `dbproxy_producer_authorities`（`stream_era` 默认 1）并在 `dbproxy_producer_streams` 增加 `stream_era` 列与外键；新增 `rotate_producer_stream_era` 存储与协议 RPC（`RotateProducerStreamEra`，oneof 36）及增量 `stream_era` 可选字段；保留全部 `PRE_PRODUCER_WATERMARK_*`、`PRE_LEASE_FENCING_*` 及 `PRE_PRODUCER_STREAM_ERA_PROTOCOL_FINGERPRINT_V2` 向后兼容指纹；`open_producer_stream` 在任何 `INSERT` 或流状态变更前按 `request.stream_era.unwrap_or(1) == authority_stream_era` 严格校验，未旋转（`era == 1`）保持向后兼容，旋转后（`era >= 2`）一律拒绝省略或过期 `stream_era` 的打开与写入（含高 `owner_epoch` 既有流与备份中不存在的新流），直至恢复方显式携带新 `stream_era` 重新打开；同步更新 Rust Client 与 TypeScript SDK。
5. **P2-B8（4 项边界与并发加固/验证）**：在 `fact_archive.rs` 与 `fact_archive_memory.rs` 的 `detach_verified_archive_partition` 中加固事务内/锁内二次冷副本完整性校验，并补齐 4 项真实 PostgreSQL 与内存回归测试（全部实测通过）。
