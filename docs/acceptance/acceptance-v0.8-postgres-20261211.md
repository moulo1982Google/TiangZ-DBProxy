# v0.8 真实 PostgreSQL 18.6 验收报告（2026-12-11）

## 1. 验收身份、冻结提交与流程/模型登记

- **日期**：`2026-12-11`
- **冻结代码提交（逐字节 `git archive` 实跑对象）**：`2fc9bad6529c18bbbda1a9ca1f60ce80d53deb6d`（`main` @ `2fc9bad`，父提交 `dec119b`，`git archive --format=tar.gz` 归档 SHA-256 `e1b3709c3e0683d17e05814aef1034793c9790fff9abac8df9583ccb35a79a8f`，**0 未提交改动**）
- **RunId**：`v08_pg_accept_20261211_final`（基于冻结提交 `2fc9bad` 的全量 15/15 真实 PostgreSQL 18.6 回归 + 两项真实数据库负向 SQL 证伪；取代早期基于未提交工作区的 `v08_pg_accept_20261211_r1b` / `_r1b_r2`）
- **覆盖范围**：
  - Wave R1-B 修复项：`P1-B1`（`dbproxy_lease_requests` 有界保留清理）、`P2-B3`（能力声明绑定持久性 + Postgres 能力开关）、`P2-B4`（`dbproxy_producer_sealed_epochs` 按代持久封口）、`P2-B5`（`stream_era` 回退隔离含 R2 `P1-1` `open_producer_stream` 双绕过修补）、`P2-B8`（4 项并发/篡改加固）与真实 PostgreSQL 18.6 集成验收（`P1-B2`）。
  - 第 1 轮独立高风险复评新增必改项 **`P1-N1`**：`dbproxy_producer_sealed_epochs` 有界保留期清理（`dbproxy_producer_sealed_epochs_purge_scan` 索引、`producer_sealed_epoch_purge.sql` 同维护连接清理、`storage.producerSealedEpochRetentionSecs` 配置、`dbproxy_producer_sealed_epoch_purge_*` 指标、`MemoryBackend` 与 `capacity.rs` 对齐、历史远古代次重封 `OperationExpired` 与 `sealed_max_epoch / sealed_last_seq` 快路径保留），以及迁移 `018` 原地更新说明与 5 项非阻断遗留登记（见 [迁移 018–020 与回退限制](../migrations-and-downgrade.md#5-遗留与后续v08-复评登记不阻断合入)）。
- **明确不在本轮代码范围**：`P2-B1`（旧 `dbproxy_append_records` / `CommitRecords` 切换）、`P2-B2`（归档服务端 RPC / CLI）、`P2-B6`（`LoadMultiTransaction` 跨查询）、`P2-B7`（调用方 `lease_fences` 接入），以及已登记的 5 项非阻断复评建议（`P2-N2`–`P2-N6`）。
- **流程与模型归属如实登记（Honest Provenance Registration）**：
  - 第 1 轮高风险独立只读复评：`Claude Fable 5.1`（`gds-reviewer-critical`，high 档，独立只读上下文），对 `64bba09` 给出“修复 P1-N1 后可合并”结论。
  - 早期 Wave R1-B 提交（`64bba09`）自报实现与冷审模型为 `Gemini 4 Neon (XHigh)` 与 `Gemini 4 Carbon (High)`：该自报身份无法仅凭 git 元数据外部核验，且自报强度 `XHigh` 与 2026-12-01 起取消 `xhigh` 档位的项目规则存在冲突；此处按客观事实如实登记，不将其表述为“已外部核验的异模型证明”。
  - 本次 `2fc9bad`（P1-N1 修复 + 跟随文档）及 `v08_pg_accept_20261211_final` 全量 15/15 真实 PostgreSQL 18.6 与两项负向 SQL 证伪均针对冻结提交 SHA 逐字节独立重新执行。

## 2. 共享测试主机环境与资源隔离

本次真实数据库验收在共享 Linux 测试主机上以完全隔离的一次性容器与一次性网络执行，未触碰任何既有服务、容器、卷或数据库：

- **PostgreSQL 镜像与版本**：`postgres:18.6-bookworm`
  - `SELECT version();`：`PostgreSQL 18.6 (Debian 18.6-1.pgdg12+2) on x86_64-pc-linux-gnu, compiled by gcc (Debian 12.2.0-14+deb12u1) 12.2.0, 64-bit`
- **PostgreSQL 容器资源上限**：`--cpuset-cpus 14-17,42-45 --cpus 4 --memory 8g`（NUMA 节点 1，`-c max_connections=150 -c shared_buffers=512MB`）
- **测试工作台容器资源上限**：`--cpuset-cpus 20-27,48-55 --memory 16g`（镜像 `rust:1.91-bookworm`，`rustc 1.91.1 (ed61e7d7e 2025-11-07)`，`cargo 1.91.1 (ea2d97820 2025-10-10)`；源码通过 `git archive 2fc9bad` 导出至一次性目录，独立 `CARGO_HOME` 与 `CARGO_TARGET_DIR`，不触碰共享缓存卷）
- **执行期宿主并发负载观测（`v08_pg_accept_20261211_final`）**：
  - 基线观测：`uptime` `up 15 days, 14:45, 0 users, load average: 2.21, 2.44, 2.26`；内存 `94 GiB total / 23 GiB used / 35 GiB free / 35 GiB buff/cache / 69 GiB available`（Swap `8.0 GiB total / 3.8 GiB used`）
  - 运行期观测：`uptime` `up 15 days, 14:45, 0 users, load average: 2.28, 2.45, 2.27`；内存 `94 GiB total / 23 GiB used / 35 GiB free / 35 GiB buff/cache / 69 GiB available`
  - 宿主机并发容器：执行前运行中 `36` 个（总计 `54` 个）；运行期叠加一次性 PG 容器与一次性工作台容器共运行中 `38` 个；验收与负向证伪全部结束后已清理全部一次性容器、一次性网络、临时归档与构建目录，核验回落至运行中 `36` 个 / 总计 `54` 个，**遗留容器 `0`、遗留网络 `0`、遗留目录 `0`**。
- **独立一次性测试库**：每个套件、独立 `fact_archive` 用例以及两项负向证伪均使用独立空库（`db_pw_final`、`db_la_final`、`db_fa_e2e_final`、`db_fa_tamper_final`、`db_fa_backfill_final`、`db_si_final`、`db_red_sealed_final`、`db_red_lease_final`），并以 `--test-threads=1` 串行执行各套件内用例，避免跨用例全局表统计干扰。

## 3. 真实 PostgreSQL 18.6 执行命令与结果总览

### 3.1 执行命令

在一次性工作台容器内直接从 `git archive 2fc9bad6529c18bbbda1a9ca1f60ce80d53deb6d` 解包源码，先预编译全部 4 个存储集成测试目标，枚举全部 `#[ignore]` 用例确认清单为 **15 项（5 + 4 + 3 + 3）无遗漏**，随后逐库串行执行：

```bash
# 预编译与 15 项清单核对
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

> 说明：`fact_archive` 中 3 项 PG 用例因不可变触发器禁止清理已创建分区且 `rebuild_archive_index_from_cold_and_hot` 会审计库内全部已验证分区，故按用例级独立空库逐项执行，确保 3/3 真实执行。

### 3.2 真实 PostgreSQL 18.6 逐用例结果（15/15 全部通过，0 失败，0 跳过）

| 套件 | 独立测试库 | 用例名 | 关联修复项 | 执行状态 | 套件耗时 |
|---|---|---|---|---|---|
| `producer_watermark` | `db_pw_final` | `postgres_concurrent_purge_retired_producer_results_and_seal_producer_epoch` | `P2-B8(d)` | PASS | 4.26s（5 passed, 0 failed） |
| `producer_watermark` | `db_pw_final` | `postgres_multi_epoch_sealed_last_seq_and_stream_era_rollback_isolation` | `P2-B4` / `P2-B5` | PASS | 同上 |
| `producer_watermark` | `db_pw_final` | `postgres_open_producer_stream_rejects_omitted_stream_era_after_rotation_bypasses` | `P2-B5` / R2 `P1-1` | PASS | 同上 |
| `producer_watermark` | `db_pw_final` | `postgres_producer_sealed_epoch_retention_purge_and_ancient_seal_expiry` | **`P1-N1`** | PASS | 同上 |
| `producer_watermark` | `db_pw_final` | `postgres_producer_watermark_lifecycle_ttl_exclusion_and_bounded_purge` | 基线回归 | PASS | 同上 |
| `lease_authority` | `db_la_final` | `postgres_lease_lifecycle_idempotency_and_monotonic_epoch` | 基线回归 | PASS | 3.62s（4 passed, 0 failed） |
| `lease_authority` | `db_la_final` | `postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh` | `P1-B1` | PASS | 同上 |
| `lease_authority` | `db_la_final` | `postgres_rotate_lease_authority_era_mutual_exclusion_with_inflight_fenced_writes` | `P2-B8(c)` | PASS | 同上 |
| `lease_authority` | `db_la_final` | `postgres_same_transaction_fencing_reverse_order_concurrency_and_era_rotation` | 基线回归 | PASS | 同上 |
| `fact_archive` | `db_fa_e2e_final` | `postgres_immutable_fact_archive_triggers_five_stage_detach_cold_read_and_rebuild` | 基线回归 | PASS | 0.73s（1 passed, 0 failed） |
| `fact_archive` | `db_fa_tamper_final` | `postgres_detach_rejects_cold_copy_tampered_between_probe_and_commit` | `P2-B8(a)` | PASS | 0.71s（1 passed, 0 failed） |
| `fact_archive` | `db_fa_backfill_final` | `postgres_backfill_legacy_append_records_interleaved_with_concurrent_commit_records` | `P2-B8(b)` | PASS | 1.44s（1 passed, 0 failed） |
| `schema_indexes` | `db_si_final` | `history_heavy_queries_use_bounded_index_access_and_preserve_stats` | 索引审计 | PASS | 13.40s（3 passed, 0 failed） |
| `schema_indexes` | `db_si_final` | `initialization_and_drift_checks_cover_primary_secondary_and_partition_indexes` | 018/019/020 索引契约（含 `P1-N1` 索引） | PASS | 同上 |
| `schema_indexes` | `db_si_final` | `invalid_concurrent_index_is_rejected_and_can_be_repaired` | 并发建索引恢复 | PASS | 同上 |

**合计**：针对冻结提交 `2fc9bad` 在真实 PostgreSQL 18.6 共执行 **15** 项集成用例，**15 passed / 0 failed / 0 skipped**（无任何 `0 passed` 误判）。

关键验证观测：
- **`P1-N1`（`db_pw_final`）**：实测确认 `dbproxy_producer_sealed_epochs_purge_scan` 索引通过启动索引校验；当 `dbproxy_producer_results` 中仍存在对应代次结果行时，老化至 10 天前的已封代次（epochs 1–3）调用 `purge_expired_producer_sealed_epochs` 返回 `0` 不误删；排空结果行后，另开事务对 epoch 1 加 `FOR UPDATE` 行锁时 `LIMIT 1` 借助 `FOR UPDATE SKIP LOCKED` 无阻塞跳过 epoch 1 并删除 1 条未锁超期行，释放锁后按 `batch_size=2` 删完余下 2 条，新鲜的 epoch 4 保持完好；重封已被清理的远古代次（epochs 1–3，`< sealed_max_epoch`）确定返回 `OperationExpired`；进一步老化并清理最新已封代次 epoch 4（`== sealed_max_epoch`）的表行后，通过 `dbproxy_producer_streams.(sealed_max_epoch, sealed_last_seq)` 快路径重封同 `last_seq` 仍幂等成功、异 `last_seq` 仍确定返回 `ProducerSealedEpochConflict`。
- **`P2-B5` / R2 `P1-1`（`db_pw_final`）**：权威代次旋转 `1 -> 2` 后，(a) 旧写入方以更高 `owner_epoch = 2` 且省略 `stream_era: None` 重开既有活跃流与已封存流均确定返回 `ProducerStreamEraStale { expected: 1, actual: 2 }` 且数据库行原封不动；(b) 备份中不存在的新流以 `stream_era: None` 或 `Some(1)` 打开均被拒绝且插入行数为 `0`；仅在显式携带 `stream_era: Some(2)` 后解锁或创建成功。
- **`schema_indexes`（`db_si_final`）**：验证迁移 `018`–`020` 全部 **28 张表主键、30 项辅助/唯一索引（含新增 `dbproxy_producer_sealed_epochs_purge_scan`）与 32 个快照分区主键** 全部通过结构与漂移校验；10 万行历史数据 `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` 审计保持全索引扫描（ledger `0.036ms` vs 无索引 `17.067ms`、outbox `0.048ms` vs `20.919ms`、stats `0.063ms` vs `22.821ms`）。
- **`P2-B8(c)` / `P2-B8(d)` / `P2-B8(a)` / `P2-B8(b)`**：在冻结提交 `2fc9bad` 上全部一次通过，零死锁、零旧 era 漏写、冷存中途篡改与删除均拦截回滚、并发交错回填逐行 0 差异。

## 4. 真实 PostgreSQL 18.6 负向证伪证明（撤掉清理 SQL 必转 RED）

在一次性工作台副本中，分别将两份清理 SQL 临时替换为合法双参数空操作（始终返回 `0::BIGINT`、不删除任何行），针对独立空库重新编译并执行目标用例，随后立即恢复原文件：

```sql
SELECT CASE WHEN $1::BIGINT IS NOT NULL AND $2::BIGINT IS NOT NULL THEN 0::BIGINT ELSE 0::BIGINT END;
```

### 4.1 P1-N1 负向证伪（`producer_sealed_epoch_purge.sql`）

执行目标：`postgres_producer_sealed_epoch_retention_purge_and_ancient_seal_expiry`（独立空库 `db_red_sealed_final`），实际退出码 **`101`**：

```text
test postgres_producer_sealed_epoch_retention_purge_and_ancient_seal_expiry ... FAILED

thread 'postgres_producer_sealed_epoch_retention_purge_and_ancient_seal_expiry' panicked at crates/dbproxy-storage/tests/producer_watermark.rs:1390:9:
assertion `left == right` failed: SKIP LOCKED must skip locked epoch 1 and delete 1 unlocked aged row
  left: 0
 right: 1

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 4 filtered out; finished in 0.74s
```

本地同步验证：将 `crates/dbproxy-storage/src/producer_sealed_epoch_purge.sql` 替换为 `SELECT 0::BIGINT` 后，单元测试 `cargo test -p tiangz-dbproxy-storage --lib producer_watermark -j 2` 同样以非零退出失败（`sealed_epoch_purge_sql_enforces_cutoff_no_results_skip_locked_and_limit` 断言 `sql.contains("WITH due AS MATERIALIZED")` 失败）。

### 4.2 P1-B1 负向证伪（`lease_request_purge.sql`）

执行目标：`postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh`（独立空库 `db_red_lease_final`），实际退出码 **`101`**：

```text
test postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh ... FAILED

thread 'postgres_lease_request_retention_purge_deletes_aged_and_preserves_fresh' panicked at crates/dbproxy-storage/tests/lease_authority.rs:537:5:
assertion `left == right` failed: first bounded purge batch must delete 2 aged rows
  left: 0
 right: 2

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 3 filtered out; finished in 0.63s
```

## 5. 本地全量回归验证汇总（冻结提交 `2fc9bad`）

在 Windows 工作区按顺序执行完整本地验证门禁（`-j 2`）：

| 命令 | 结果 | 计数与备注 |
|---|---|---|
| `cargo fmt --all -- --check` | PASS | 退出码 `0` |
| `cargo clippy --workspace --all-targets -j 2 -- -D warnings` | PASS | 退出码 `0`，0 warnings |
| `cargo test --workspace -j 2` | PASS | 退出码 `0`；**414 passed / 0 failed / 138 ignored**（含 `tiangz-dbproxy-storage --lib` 110 passed / 3 ignored、`tiangz-dbproxy-server --lib` 113 passed、`tiangz-dbproxy-server --test producer_watermark` 13 passed、`tiangz-dbproxy-storage --test producer_watermark` 5 ignored） |
| `cargo build --bins -j 2 && npm run test:typescript` | PASS | 退出码 `0`；**41 passed / 0 failed / 0 skipped**（`protocol-lock.ts` 逐字节无差异，含针对最新编译 `tiangz-dbproxy-server` 与 `tiangz-lease-authority` 的真实 TCP 端到端回归） |
| `npm run verify:doc-links` | PASS | 退出码 `0`；**129** 个 Markdown 文件，0 个失效或非法链接 |
| `git diff --check` | PASS | 退出码 `0` |

## 6. v0.8 修复项落地摘要

1. **P1-N1（`dbproxy_producer_sealed_epochs` 有界保留清理）**：在 `018_producer_watermarks.sql` 与 `schema_indexes.rs` 新增并校验 `dbproxy_producer_sealed_epochs_purge_scan (sealed_at, tenant_id, producer_id, epoch)`；新增 `crates/dbproxy-storage/src/producer_sealed_epoch_purge.sql`（`WITH due AS MATERIALIZED ... WHERE e.sealed_at < cutoff AND NOT EXISTS (... dbproxy_producer_results ...) ORDER BY e.sealed_at, e.tenant_id, e.producer_id, e.epoch FOR UPDATE SKIP LOCKED LIMIT $2` → `DELETE ... USING due`）；通过 `PostgresSnapshotStore::purge_expired_producer_sealed_epochs` / `StorageBackend::purge_expired_producer_sealed_epochs` 在 `run_producer_result_purge_worker` 同一维护连接周期内紧随结果清理执行（`statement_timeout='5s'; lock_timeout='100ms'`）；在 `config.rs` / `configs/dbproxy.schema.json` 新增 `storage.producerSealedEpochRetentionSecs`（默认 7 天 `604800`，范围 `3600..=315360000`，先于密钥读取校验）与 `dbproxy_producer_sealed_epoch_purge_{batches,deleted,failures}_total` 指标；对齐 `MemoryBackend` 与 `capacity.rs`（`producer_watermark_receipt` + `sealed_at`）；保留 `dbproxy_producer_streams.(sealed_max_epoch, sealed_last_seq)` 快路径，对已清理的更早历史代次重封返回 `OperationExpired`。
2. **P1-B1（`dbproxy_lease_requests` 有界保留清理）**：`crates/dbproxy-storage/src/lease_request_purge.sql` 在独立维护连接上分批清理过期租约回执，`dbproxy-server` 与 `tiangz-lease-authority` 共用清理 worker 与 Prometheus 指标。
3. **P2-B3（能力声明绑定存储持久性 + Postgres 能力开关）**：`MemoryBackend` 默认关闭 `producer_watermark_enabled` 与 `lease_fencing_enabled`，`postgresRedis` 默认启用并支持通过配置开关灰度关闭。
4. **P2-B4（按代持久保存 `sealed_last_seq`）**：`dbproxy_producer_sealed_epochs` 按代记录 `last_seq`，保留期内重封早期代次同 `last_seq` 幂等成功、异 `last_seq` 返回 `ProducerSealedEpochConflict`，超期清理后返回 `OperationExpired`。
5. **P2-B5（生产者流数据库回退隔离 `stream_era`）**：`dbproxy_producer_authorities.stream_era` 与 `RotateProducerStreamEra`（oneof `36`）隔离旧写入方，`open_producer_stream` 在任何 `INSERT` 或状态变更前校验 `request.stream_era.unwrap_or(1) == authority_stream_era`。
6. **P2-B8（4 项边界与并发加固/验证）**：`detach_verified_archive_partition` 事务内/锁内二次冷存校验（残留外部窗口依赖冷存不可变与可 `reattach` 副本，已登记至 [遗留与后续](../migrations-and-downgrade.md#5-遗留与后续v08-复评登记不阻断合入)），以及 4 项真实 PostgreSQL 与内存并发回归测试。
