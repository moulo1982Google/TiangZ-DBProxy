# TiangZ DBProxy 验收、长稳与诊断报告归档

本目录集中归档历史验收记录、真实 PostgreSQL/Redis 回归证据、云上长稳报告、索引验证、故障复现与阶段交接文档，按**日期（由新到旧）与主题**组织。现行架构、协议与运维手册见 [文档索引](../README.md)。

## 2026-12：v0.8 演进真实存储验收

| 日期 | 文档 | 主题与摘要 |
| --- | --- | --- |
| 2026-12-11 | [acceptance-v0.8-postgres-20261211.md](acceptance-v0.8-postgres-20261211.md) | v0.8 真实 PostgreSQL 18.6 验收报告（冻结提交 `2fc9bad`、`v08_pg_accept_20261211_final`：水位线/租约/归档/索引 15/15 用例与 `P1-N1`/`P1-B1` 两项负向 SQL 证伪） |

## 2026-10：回执退休负载对照与云上 24h 故障长稳

| 日期 | 文档 | 主题与摘要 |
| --- | --- | --- |
| 2026-10-15 | [acceptance-operation-retirement-20261015.md](acceptance-operation-retirement-20261015.md) | 多记录事务回执退休：负载对照 |
| 2026-10-07 | [cloud-fault-soak-acceptance-2026-10-07.md](cloud-fault-soak-acceptance-2026-10-07.md) | 0.7 DBProxy 云端 24 小时故障长稳终验（R7 30/960/1440m 120 故障） |
| 2026-10-02 | [cloud-fault-soak-2026-10-02.md](cloud-fault-soak-2026-10-02.md) | 2C4G / 100 玩家云上故障长稳完整过程与历轮记录 |
| 2026-10-01 | [remote-capacity-2c4g-100-2026-10-01.md](remote-capacity-2c4g-100-2026-10-01.md) | 云上 2C4G / 100 玩家混合负载实测与复测 |

## 2026-09-22 – 09-30：索引与回执清理综合验收总纲、交接与方法

| 日期 / 类型 | 文档 | 主题与摘要 |
| --- | --- | --- |
| 2026-09-30 | [acceptance-mixed-workload-20260930.md](acceptance-mixed-workload-20260930.md) | 六类混合业务工具：功能核验 |
| 2026-09-29 | [acceptance-remaining-20260929.md](acceptance-remaining-20260929.md) | 索引、清理与故障验收：当前剩余事项总表 |
| 2026-09-22 | [handoff-index-acceptance-20260922.md](handoff-index-acceptance-20260922.md) | 索引、回执清理与性能验收交接 |
| 测试计划 | [acceptance-performance-fault-test-plan.md](acceptance-performance-fault-test-plan.md) | DP 索引与回执清理：验收、性能、故障测试计划 |
| 方法说明 | [acceptance-fault-under-load.md](acceptance-fault-under-load.md) | 持续负载中的单项故障注入方法 |
| 工具说明 | [acceptance-fixed-rate-probe.md](acceptance-fixed-rate-probe.md) | 普通读写与回执清理定速校准工具 |

## 2026-09-29：单项故障、回执清理、Outbox 与多租户压力验收

### 启动、结构与运行中索引
- [acceptance-startup-schema-20260929.md](acceptance-startup-schema-20260929.md) — A01/A03：真实进程启动与结构损坏矩阵
- [acceptance-runtime-index-20260929.md](acceptance-runtime-index-20260929.md) — F08：运行中清理索引损坏与恢复

### 回执清理正确性、停机与强杀
- [acceptance-cleanup-content-20260929.md](acceptance-cleanup-content-20260929.md) — A05/A15：清理前后完整内容与事务并发
- [acceptance-cleanup-metrics-20260929.md](acceptance-cleanup-metrics-20260929.md) — A07/A16：真实清理批次与故障监控
- [acceptance-cleanup-shutdown-20260929.md](acceptance-cleanup-shutdown-20260929.md) — A14：清理任务三个阶段的正常停止
- [acceptance-cleanup-sigkill-20260929.md](acceptance-cleanup-sigkill-20260929.md) — F03：清理已删未提交时强杀服务
- [acceptance-cleanup-postcommit-20260929.md](acceptance-cleanup-postcommit-20260929.md) — F04：清理提交后、指标前强杀
- [acceptance-f07-a06-20260929.md](acceptance-f07-a06-20260929.md) — F07 锁冲突与 A06 回执时间补测

### 数据库、网络与可靠 Redis 故障
- [acceptance-write-precommit-20260929.md](acceptance-write-precommit-20260929.md) — F01：真实进程写入提交前终止数据库连接
- [acceptance-postgres-restart-20260929.md](acceptance-postgres-restart-20260929.md) — F05：普通写入和清理期间恢复原 PG 卷
- [acceptance-f06-netcut-20260929.md](acceptance-f06-netcut-20260929.md) — F06 真实断网：失败定位与复测
- [acceptance-wal-log-full-20260929.md](acceptance-wal-log-full-20260929.md) — F10：受限 WAL 满与日志写入失败
- [acceptance-reliable-redis-20260929.md](acceptance-reliable-redis-20260929.md) — F11：可靠 Redis 确认间隙、重启与并发清理

### Outbox、缓存修复与监控容错
- [acceptance-outbox-routes-20260929.md](acceptance-outbox-routes-20260929.md) — A12：Outbox 同键路由组合与锁定前缀
- [acceptance-outbox-publish-crash-20260929.md](acceptance-outbox-publish-crash-20260929.md) — F13：实际发布后、PG 确认前强杀与消费去重
- [acceptance-outbox-costs-20260929.md](acceptance-outbox-costs-20260929.md) — P07：Outbox 分布与持续轮询成本
- [acceptance-repair-costs-20260929.md](acceptance-repair-costs-20260929.md) — P06 部分：缓存修复完整 SQL、半数行锁与热点合并成本
- [acceptance-monitor-listener-20260929.md](acceptance-monitor-listener-20260929.md) — F15 补测：真实监控监听器停止，业务与清理继续
- [acceptance-monitoring-path-20260929.md](acceptance-monitoring-path-20260929.md) — F15 补测：监控采集失败时业务独立提交

### 多租户与多进程并发对照
- [acceptance-p01-20260929.md](acceptance-p01-20260929.md) — P01：双租户批量读取对照
- [acceptance-shared-cleanup-20260929.md](acceptance-shared-cleanup-20260929.md) — P09 部分：单进程与双进程清同库
- [acceptance-tenant-pressure-20260929.md](acceptance-tenant-pressure-20260929.md) — A13 / P09 部分：A 清理十万积压，B 固定读写

## 2026-09-23 – 09-26：恢复契约、性能成本与 2 小时持续运行

| 日期 | 文档 | 主题与摘要 |
| --- | --- | --- |
| 2026-09-26 | [v0.7-recovery-acceptance.md](v0.7-recovery-acceptance.md) | 0.7 恢复契约的隔离验收（7 项真实 PG/Redis 用例） |
| 2026-09-24 | [acceptance-fault-network-storage-20260924.md](acceptance-fault-network-storage-20260924.md) | 持续负载下的网络与存储故障：F06、F10 |
| 2026-09-24 | [acceptance-fault-process-20260924.md](acceptance-fault-process-20260924.md) | 真实进程故障：F09 连接额度、F15 租户隔离、F04 清理中强杀 |
| 2026-09-24 | [acceptance-p04-20260924.md](acceptance-p04-20260924.md) | P04：100 万条回执同时到期 |
| 2026-09-23 | [acceptance-p08-2h-20260923.md](acceptance-p08-2h-20260923.md) | P08：两小时持续运行 |
| 2026-09-23 | [acceptance-p02-20260923.md](acceptance-p02-20260923.md) | P02：新增索引的写入成本 |
| 2026-09-23 | [acceptance-p05-20260923.md](acceptance-p05-20260923.md) | P05：回执清理开与关的业务影响对照 |
| 2026-09-23 | [acceptance-container-server-20260923.md](acceptance-container-server-20260923.md) | 容器内运行与服务器对照 |
| 2026-09-23 | [acceptance-spike-localization-20260923.md](acceptance-spike-localization-20260923.md) | 写入尖峰定位：WAL 段文件新建 |

## 2026-09-22：全库索引审查、PG 18.6 升级、读池与尖峰定位

### 索引审查、查询改写与 PostgreSQL 18.6 升级
- [database-index-audit-20260922.md](database-index-audit-20260922.md) — DBProxy 全库索引与查询审查
- [database-index-validation-20260922.md](database-index-validation-20260922.md) — 全库索引检查与第一批修复验证
- [index-query-validation-20260922.md](index-query-validation-20260922.md) — 第二批索引与查询验证
- [cache-repair-index-validation-20260922.md](cache-repair-index-validation-20260922.md) — 缓存修复领取索引验证
- [outbox-backlog-validation-20260922.md](outbox-backlog-validation-20260922.md) — Outbox 积压方案对比
- [outbox-hybrid-validation-20260922.md](outbox-hybrid-validation-20260922.md) — Outbox 领取查询改写验证
- [postgresql-18.6-upgrade-20260922.md](postgresql-18.6-upgrade-20260922.md) — PostgreSQL 18.4 → 18.6 升级验证

### 短测、读池、负载故障与尖峰诊断
- [acceptance-run-20260922.md](acceptance-run-20260922.md) — 索引与回执清理：第一批实际执行结果
- [acceptance-probe-20260922.md](acceptance-probe-20260922.md) — 第二批：定速工具、并发补充与一次负载失败
- [acceptance-calibrated-short-20260922.md](acceptance-calibrated-short-20260922.md) — 校准后的三分钟短测
- [acceptance-client-split-20260922.md](acceptance-client-split-20260922.md) — 客户端读写分离短测对照
- [acceptance-equal-connections-20260922.md](acceptance-equal-connections-20260922.md) — 相同客户端连接数与受控写入阻塞
- [acceptance-read-pool-20260922.md](acceptance-read-pool-20260922.md) — 正式 PG 读池实施与验证
- [acceptance-read-stage-diagnosis-20260922.md](acceptance-read-stage-diagnosis-20260922.md) — 读取尖峰分段定位
- [acceptance-pacing-diagnosis-20260922.md](acceptance-pacing-diagnosis-20260922.md) — Rust 压测定时等待定位
- [acceptance-stall-diagnosis-20260922.md](acceptance-stall-diagnosis-20260922.md) — 短测尖峰：提交等待被共用连接放大
- [acceptance-tcp-fault-20260922.md](acceptance-tcp-fault-20260922.md) — SDK/TCP 慢写与断连接验证
- [acceptance-fault-under-load-20260922.md](acceptance-fault-under-load-20260922.md) — 评审轮真实库验证结果

## 2026-08-27 – 09-17：早期复现、存储路径与演练报告

| 日期 | 文档 | 主题与摘要 |
| --- | --- | --- |
| 2026-09-17 | [login-storage-comparison-20260917.md](login-storage-comparison-20260917.md) | 登录角色加载：Redis 与 PG 首轮对比 |
| 2026-09-17 | [old-cache-reproduction-20260917.md](old-cache-reproduction-20260917.md) | 缓存写超时旧读：本机复现与代码分析 |
| 2026-09-09 | [external-acceptance-result-2026-09-09.md](external-acceptance-result-2026-09-09.md) | 外网 12 小时验收结果与容量处理 |
| 2026-09-09 | [external-acceptance-start-2026-09-09.md](external-acceptance-start-2026-09-09.md) | 缓存修复与客户端切换加固：外网验收启动记录 |
| 2026-09-08 | [outbox-claim-index-review.md](outbox-claim-index-review.md) | Outbox claim 索引验证（迁移 011） |
| 2026-09-07 | [handoff-2026-09-07.md](handoff-2026-09-07.md) | 换机交接：PG 故障连接排队优化 |
| 2026-09-07 | [pg-queue-acceptance-2026-09-07.md](pg-queue-acceptance-2026-09-07.md) | PG 排队提交后的本机验收 |
| 2026-09-07 | [storage-path-acceptance-2026-09-07.md](storage-path-acceptance-2026-09-07.md) | 缓存清理、批次提交与存储路径验收 |
| 2026-09-06 | [testing-followup-2026-09-06.md](testing-followup-2026-09-06.md) | DBProxy 测试补强与工作区审查 |
| 2026-08-27 | [fault-soak-report-2026-08-27.md](fault-soak-report-2026-08-27.md) | DBProxy 100 玩家两小时故障演练报告 |
