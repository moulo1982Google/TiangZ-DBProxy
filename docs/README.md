# TiangZ DBProxy 文档索引

本页是 TiangZ DBProxy 仓库现行文档的总入口。仓库根文档见 [README](../README.md)、[性能基线](../PERFORMANCE.md)、[可观测性指南](../OBSERVABILITY.md)、[参与贡献](../CONTRIBUTING.md) 与 [本地部署依赖](../deploy/local/README.md)。

## 归档与发布说明目录

- [版本发布说明（docs/releases）](releases/README.md) — `v0.7.0-rc1` 至 `v0.8.0` 全部正式/候选发布记录
- [验收、长稳与诊断报告（docs/acceptance）](acceptance/README.md) — 按日期与主题整理的真实 PostgreSQL/Redis 验收、故障长稳、索引验证与复现记录（含 [v0.8 真实 PostgreSQL 18.6 验收报告](acceptance/acceptance-v0.8-postgres-20261211.md)）
- [历史与已替代文档（docs/history）](history/README.md) — README 历史进度流水、早期路线图与已被新契约替代的方案记录

## 核心架构与协议契约

| 文档 | 说明 |
| --- | --- |
| [架构说明](architecture.md) | 存储分层、队列、缓存修复、Outbox 与总体数据流 |
| [能力清单](capabilities.md) | DBProxy 能力总览、API 选择建议、v0.8 演进能力与语义边界 |
| [网络协议 v2](network-protocol.md) | 27 类 RPC、握手与能力协商、向后兼容指纹白名单、完整错误码与水位线/租约契约 |
| [TypeScript SDK](typescript-sdk.md) | 运行时无关 `@tiangz/dbproxy-sdk`、Transport 边界与 `WithRequestBudget` |
| [默认权威读取契约](default-read-contract.md) | `Load`/`LoadMulti` 默认读 PG 主库、显式旧读与版本下限栅栏 |
| [交易安全、托管状态机与 Outbox](trade-safety-and-outbox.md) | Trade 兼容原语、零和账本与事务内 Outbox 原子边界 |

## 存储、分区、回执与演进提案

| 文档 | 说明 |
| --- | --- |
| [数据库迁移 018–020、回执保留期与回退限制](migrations-and-downgrade.md) | 迁移 018–020、28 表索引校验、禁止直接回退 0.7.x 的两条陷阱、租约回执清理与归档切换顺序 |
| [记录删除与幂等回执保留期](record-deletion-and-receipt-retention.md) | 记录删除设计稿、已实现的普通回执清理（附录一）、多记录事务退休（附录二）与 v0.8 清理边界（附录三） |
| [PostgreSQL 快照分区](postgresql-partitioning.md) | `dbproxy_snapshots` 32 个 HASH 叶子分区布局与启动校验 |
| [容量观测与保留边界](capacity-observation.md) | 独立只读 `dbproxy_capacity` 命令、预算与逻辑表职责 |
| [提交后缓存修复清理移出请求路径](cache-repair-cleanup.md) | 有界缓存修复提示刷新与 2026-10-17 批量清理死锁修复 |
| [同库快照批次只提交一次](snapshot-batch-commit.md) | `SaveMultiSnapshot` 同库单连接批次提交与锁序说明 |
| [Commit effects 编码兼容方案（待实施）](commit-effects-versioning-plan.md) | D1 提案：`dbproxy_multi_transaction_effects` 持久编码版本列演进方案 |

## Outbox、超时预算与数据库调优

| 文档 | 说明 |
| --- | --- |
| [通用 Outbox Relay 与 Publisher](outbox-relay.md) | 版本化 `EventEnvelope`、持久路由、Redis Stream 发布与管理审计 |
| [Outbox 有界批量发布](outbox-batch-publication.md) | 同连接有界批量 `XADD` + `WAITAOF` 优化与边界 |
| [缓存操作预算与故障降级](cache-operation-budget.md) | 缓存读写超时、回源并发闸门、熔断与降级边界 |
| [PG 请求排队与重连失败冷却](postgres-request-budget.md) | 分片连接排队超时与断线重连冷却预算 |
| [PG 主库读取连接池](postgres-read-pool.md) | 每租户共享读池配置、连接数预算与一致性边界 |
| [PostgreSQL WAL 与检查点参数建议](postgres-wal-checkpoint-tuning.md) | 部署侧 `max_wal_size` / 检查点参数与偶发慢写调优建议 |
| [Rust SDK 请求总预算](client-request-budget.md) | 排队、重连与重试共享请求期限及“确定未发送”分类 |
| [可靠 Redis 的 AOF 确认与总预算](redis-durability-budget.md) | 入队与 Outbox 的 `WAITAOF` / 响应超时分层预算 |

## 运维、租约控制面、多租户与诊断

| 文档 | 说明 |
| --- | --- |
| [跨机器租约控制面（`tiangz-lease-authority`）运维指南](lease-authority-ops.md) | 独立控制面启动参数、`--memory` 与 `--postgres-url-env` 差别、只读 fail-closed、`RotateLeaseAuthorityEra` 与清理 worker |
| [持久化与故障恢复手册](durability-recovery-runbook.md) | 故障矩阵、恢复顺序、死信排障与演练命令 |
| [Docker 与进程停止信号](graceful-shutdown.md) | `SIGTERM`/`SIGINT` 优雅关闭顺序与等待预算 |
| [多租户入口 v1](multitenancy.md) | `--tenants` 凭据绑定独立后端、连接配额与隔离边界 |
| [崩溃诊断](crash-diagnostics.md) | panic / minidump / core dump 诊断开关、格式与自测说明 |
| [DBProxy 存储与请求指标](dbproxy-metrics.md) | 读池、请求三阶段与存储阶段直方图指标口径 |
| [PostgreSQL 连接排队诊断](postgres-queue-diagnostics.md) | 分片持有者、backend PID、慢占用与晚期错误观测 |
| [登录容量测量与连接预算](login-capacity-method.md) | 保活 Actor 与离线快照加载的容量测量方法 |
| [DBProxy 代码审视记录](dbproxy-code-review.md) | 关键正确性不变量、已修复高风险问题与设计收敛记录 |
