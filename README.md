> 本轮发布：`v0.8.1`（DBProxy 单独发布，2026-12-11；替代未发布 GitHub Release 的标签 `v0.8.0`）。在 `v0.8.0` 全部能力（`producer_watermark_v1` / 迁移 `018` / `P1-N1` / `stream_era`、不可变追加事实冷热归档存储 API / 迁移 `019`、`lease_fencing_v1` / 迁移 `020` / 独立 `tiangz-lease-authority` / `P1-B1` 与能力-持久性开关）之上，修复迁移 `018`–`020` 后残留的三处旧表数（`18 -> 28`）/迁移数（`15 -> 20`）测试与巡检示例断言，使 `coverage` CI 真库回归全绿；运行时、协议、迁移与 SDK 无行为改动。见 [RELEASE-v0.8.1.md](docs/releases/RELEASE-v0.8.1.md) 与 [RELEASE-v0.8.0.md](docs/releases/RELEASE-v0.8.0.md)。

# TiangZ DBProxy

[![Rust CI](https://github.com/moulo1982Google/TiangZ-DBProxy/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/moulo1982Google/TiangZ-DBProxy/actions/workflows/ci.yml)
[![nightly acceptance](https://github.com/moulo1982Google/TiangZ-DBProxy/actions/workflows/ci.yml/badge.svg?event=schedule)](https://github.com/moulo1982Google/TiangZ-DBProxy/actions/workflows/ci.yml?query=event%3Aschedule)
[![security](https://github.com/moulo1982Google/TiangZ-DBProxy/actions/workflows/security.yml/badge.svg?branch=main)](https://github.com/moulo1982Google/TiangZ-DBProxy/actions/workflows/security.yml)
[![codecov](https://codecov.io/gh/moulo1982Google/TiangZ-DBProxy/branch/main/graph/badge.svg)](https://codecov.io/gh/moulo1982Google/TiangZ-DBProxy)
[![tag](https://img.shields.io/github/v/tag/moulo1982Google/TiangZ-DBProxy?label=tag&sort=semver)](https://github.com/moulo1982Google/TiangZ-DBProxy/tags)
[![license](https://img.shields.io/github/license/moulo1982Google/TiangZ-DBProxy?label=license)](LICENSE)

当前正式发布版本为 `0.8.1`，服务与 Rust/TypeScript SDK 使用相同版本（见 [RELEASE-v0.8.1.md](docs/releases/RELEASE-v0.8.1.md)；未发布 GitHub Release 的 `v0.8.0` 标签已由 `v0.8.1` 替代，完整 `0.8` 能力与升级/回退说明见 [RELEASE-v0.8.0.md](docs/releases/RELEASE-v0.8.0.md)）。相对 `0.7.8`，`0.8.x` 引入迁移 `018`–`020`（无 DOWN 迁移，含不可直接降级回 `0.7.x` 约束与开发库旧 `018` 重置提示）、协议 v2 二十七类 RPC 与能力协商（精确向后兼容 8 个历史旧指纹含 `v0.7.8`）、生产者幂等回执水位线（`producer_watermark_v1`、`dbproxy_producer_sealed_epochs` 有界清理 `P1-N1`、`stream_era` 回退隔离）、不可变追加事实冷热归档存储 API（五阶段状态机与受控摘除）、跨机器租约控制面与同事务写入凭证（`lease_fencing_v1`、独立 `tiangz-lease-authority` 二进制、`dbproxy_lease_requests` 有界清理 `P1-B1`）以及能力-持久性绑定开关。更早版本脉络：`0.7.8` 仅更新 `Cargo.lock` 中 `serde_json` 至 `1.0.157` 修复安全公告（见 [RELEASE-v0.7.8.md](docs/releases/RELEASE-v0.7.8.md)）；`0.7.7` 收口全仓审计 P0/P1/P2 修复（见 [RELEASE-v0.7.7.md](docs/releases/RELEASE-v0.7.7.md)）；`0.7.6` 引入迁移 `017`（退休标记第二级保留期）；`0.7.5` 修复缓存修复死锁与键排序规则；`0.7.4` 引入崩溃诊断；`0.7.3` 引入迁移 `016` 与 `OPERATION_EXPIRED`；`0.7.1` 引入迁移 `013`–`015`。

完整文档导航见 [docs/README.md](docs/README.md)；协议、迁移回退限制、独立控制面运维与真实 PostgreSQL 18.6 验收分别见 [网络协议说明](docs/network-protocol.md)、[迁移 018–020 与回退限制](docs/migrations-and-downgrade.md)、[LeaseAuthority 运维指南](docs/lease-authority-ops.md) 与 [v0.8 PostgreSQL 18.6 验收报告](docs/acceptance/acceptance-v0.8-postgres-20261211.md)。历史版本说明见 [docs/releases/README.md](docs/releases/README.md)，更早的 `v0.6.x` 发布摘要、验收流水与 0.7 开发期专题说明已整理到 [docs/history/readme-history.md](docs/history/readme-history.md)。

TiangZ DBProxy 是独立的 Rust 持久化服务项目。

它负责通用的：

- 玩家、Item、任务等快照的读取与写入
- Revision 和 Compare-And-Swap 版本校验
- 重试幂等与请求去重（PG 普通回执至少保留 `storage.receiptRetentionHours`，默认 24 小时、下限 1 小时；多记录事务回执保留 `storage.operationReceiptRetentionDays`，默认 30 天，之后只留操作号标记，迟到查询或重提返回 `OPERATION_EXPIRED`；标记再保留 `storage.retiredOperationRetentionDays`，默认 7 天，之后删除）
- Redis 缓存、PostgreSQL/MySQL/MongoDB 等存储适配
- 监控、故障恢复和部署协议

DBProxy 不依赖 TiangZ Runtime，也不包含任何游戏玩法。TiangZ 只向它提供稳定的快照 Payload、Schema 和 Repository 适配逻辑。

本地新增多租户入口 `--tenants`：凭据绑定独立后端，可共用 PostgreSQL/Redis 实例但分别使用独立 database/逻辑 DB；连接配额与观测按租户区分。原 --config 不变。用法、约束及真实存储未验收范围见 [多租户 v1](docs/multitenancy.md)。

## 当前状态

核心组件与持久化能力如下（完整文档导航见 [docs/README.md](docs/README.md)；较早的 `v0.6.x` 发布明细与 0.7 开发期流水已移至 [docs/history/readme-history.md](docs/history/readme-history.md)；历史验收进度见 [当前剩余清单（2026-09-29）](docs/acceptance/acceptance-remaining-20260929.md) 与 [索引与验收交接](docs/acceptance/handoff-index-acceptance-20260922.md)）：

- 生产者幂等回执水位线（`producer_watermark_v1`）：按 `(tenant_id, producer_id, epoch, seq)` 唯一映射保留前缀 `tz:ps:v1:`，`dbproxy_producer_sealed_epochs` 按代记录 `last_seq`，`dbproxy_producer_authorities.stream_era` 与 `RotateProducerStreamEra` 提供回退隔离，后台分批清扫合格回执且支持 `storage.producerWatermarkEnabled` / `storage.producerWatermarkPurgeEnabled` 开关
- 跨机器租约控制面与同事务写入凭证（`lease_fencing_v1`）：支持两段式 `pending → active` 租约、受保护写同事务 `LeaseFenceToken` 校验、只读/失主 fail-closed、`RotateLeaseAuthorityEra`、`dbproxy_lease_requests` 有界清理（`storage.leaseRequestRetentionSecs` 等）以及独立纯 PostgreSQL 二进制 `tiangz-lease-authority`，见 [LeaseAuthority 运维指南](docs/lease-authority-ops.md)
- 不可变追加事实冷热归档存储引擎（迁移 `019`）：在 `PostgresSnapshotStore` 存储 API 层提供跨冷热永久唯一索引、五阶段状态机（`open → sealed → copied → verified → detached`）与受控摘除触发器；切换顺序与后续 RPC/CLI 规划见 [迁移 018–020 与回退限制](docs/migrations-and-downgrade.md)

- `RecordKey`：`namespace + key`
- `Revision`：由 DBProxy 生成的单调版本号
- `SnapshotWrite`：带 `expected_revision` 的条件写入
- `request_id`：重试时必须保持不变的幂等键
- `InMemorySnapshotStore`：只用于测试，不保证重启恢复
- `TransactionalWrite`：带 `operation_id`、期望版本、完整快照和持久化操作结果
- `TransactionReceipt`：按`operation_id + RecordKey`读取第一次提交保存的Revision和业务结果
- `MultiRecordTransactionalWrite`：在一个 PostgreSQL 事务中原子提交多条完整记录，适合跨玩家交易、奖励转移等业务
- `MultiRecordTransactionReceipt`：按`operation_id + 多个RecordKey`恢复整组提交结果；重复提交返回同一结果
- `InMemoryTransactionalStore`：验证事务提交、CAS 冲突和原始结果重试语义
- `PostgresSnapshotStore`：PostgreSQL 权威快照、CAS、幂等写入和关键事务收据
- `dbproxy_snapshots`：按完整 RecordKey 路由到 32 个 PostgreSQL HASH 叶子分区，DBProxy 始终访问逻辑父表
- `RedisSnapshotCache`：只缓存 PostgreSQL 已提交的快照
- `TieredSnapshotStore`：先提交 PostgreSQL 和 durable repair，再尽力刷新 Redis；缓存失败不改变权威提交结果
- `PostgresCacheRepairQueue`：与权威写入同事务提交的缓存修复目标，支持租约、指数退避、死信和定点重放
- `TieredSnapshotStore::repair_cache`：从 PostgreSQL 重建缓存，或删除数据库中已不存在的旧缓存
- `SnapshotFlushQueue`：按 `RecordKey` 合并普通快照，只保留最新值；关键事务不进入该队列
- `SnapshotFlushQueue::flush` 与 `flush_until_empty`：限制每轮写入量和最大轮数，失败保留请求并返回剩余积压
- `RedisSnapshotBacklog`：把尚未落 PostgreSQL 的普通快照保存到独立 Redis backlog，支持 lease、ACK、释放、续租和过期回收
- `TradeTransaction`：原子提交交易状态、多记录CAS、不可变平衡账本、Outbox和完整回执
- `PostgresOutboxQueue`：租约/重试/死信 worker，把交易事件至少一次发布到 AOF 确认的 Redis Stream
- `dbproxy-protocol`：v2 Protobuf、协议指纹、8 MiB frame 和 1 MiB 应用 Payload 默认上限
- `dbproxy-server`：内部令牌握手、按 RecordKey 分片的真实存储连接，以及 backlog/cache-repair/outbox worker
- `MemoryBackend`：保留Revision、CAS、幂等和多记录原子语义的易失后端，用于隔离网络/协议/调度成本；不会连接PostgreSQL或Redis
- `dbproxy-client`：Rust 异步客户端及多连接池；TiangZ 不需要引用存储 crate
- `@tiangz/dbproxy-sdk`：TypeScript稳定类型、参数校验、防御性Payload复制、多记录事务和可插拔Transport；不绑定Node、Deno或TiangZ
- `fault_matrix.ps1`：在笔记本限额容器中显式停止/恢复 Redis/PostgreSQL，验证 AOF、积压、自动重连和缓存修复边界
- `network_smoke.ps1`：验证 Rust SDK -> TCP -> DBProxy -> Redis/PostgreSQL 完整闭环

TiangZ主仓库已经提供首个Player Snapshot Repository和Rust Host Transport适配；这些领域Payload与恢复逻辑不属于本仓库。交易 API 只提供通用状态/CAS/账本/Outbox 原子边界，所有权、价格、余额和风控仍由主工程的领域 Repository 决定。架构、演练、分区和审视结果分别见[架构说明](docs/architecture.md)、[恢复手册](docs/durability-recovery-runbook.md)、[两小时故障演练报告](docs/acceptance/fault-soak-report-2026-08-27.md)、[PostgreSQL 快照分区](docs/postgresql-partitioning.md)、[交易安全说明](docs/trade-safety-and-outbox.md)和[代码审视记录](docs/dbproxy-code-review.md)。

如果需要向外部介绍 DBProxy 的能力、接口选择和边界，见[DBProxy 能力清单](docs/capabilities.md)。

## 启动配置

默认`load/load_multi`读取PG主库已提交状态，失败返回错误，不退回缓存；批量使用同一数据库语句快照。允许旧数据须显式调用`load_cached/load_cached_multi`（TypeScript：`LoadCached/LoadCachedMulti`），可携带版本下限。保留配置`authoritativeReadNamespaces`作为额外禁止缓存读取的保护，而非默认正确性的前提。见[默认读取契约与升级](docs/default-read-contract.md)。

容器停止时，服务入口统一处理 SIGTERM/SIGINT，Windows 保留 Ctrl+C。关闭顺序、等待预算、镜像升级要求及回归方法见[优雅关闭说明](docs/graceful-shutdown.md)。

缓存与 PG 回源的等待预算现分离：`storage.cacheOperationTimeoutMs` 默认 200 ms，`cacheFallbackTimeoutMs` 仍默认 2,000 ms。升级兼容、正确性边界与测试见[缓存操作预算](docs/cache-operation-budget.md)。可靠 Redis AOF/MQ 确认不使用该缓存预算。

PG 请求分片现使用独立的连接排队预算与重连失败冷却：`storage.postgresConnectionWaitTimeoutMs` 默认 2,000 ms，`storage.postgresReconnectCooldownMs` 默认 500 ms。只限制取得连接前的等待，不缩短已发送 SQL/事务的执行时间；提交后修复 ACK 排队失败保留修复目标。范围、兼容和验证见[PG 请求预算](docs/postgres-request-budget.md)，后续演练安排见[交接记录](docs/acceptance/handoff-2026-09-07.md)。

PG TCP 连接增加缺省网络保护：Linux 上未获 TCP 确认的数据采用 30 秒发送超时，空闲连接配置保活探测；显式连接参数优先，包括零值。它不是 SQL 执行时限，也不能把超时当成确定未提交。平台差异、连接参数单位及真实断网换地址证据见[断网保护与验收](docs/acceptance/acceptance-f06-netcut-20260929.md)。

PG 主库读取现使用每租户共享的小连接池，`storage.postgresReadConnections` 默认 2，写连接仍由 `storage.shards` 控制；读取不再固定排在写分片后面。每租户总连接数为 `shards + postgresReadConnections + 2`，部署前须合计所有租户和实例。配置、读取一致性、取消边界见[PG 读取连接池](docs/postgres-read-pool.md)，本轮实测及未通过项见[实施验证报告](docs/acceptance/acceptance-read-pool-20260922.md)。独立读池功能通过不代表短测达标；保留尖峰漏发和测试夹具冲突的原始失败证据。

PostgreSQL 的 WAL 与检查点参数（`max_wal_size`、`min_wal_size` 等）属于部署配置，DBProxy 不设置它们。实测它们不影响正确性和 P99，只影响约 0.01% 的偶发几十毫秒慢写；推荐值、监控方法和云 PG 服务的注意事项见[WAL 与检查点参数](docs/postgres-wal-checkpoint-tuning.md)。

后续[读取分段定位报告](docs/acceptance/acceptance-read-stage-diagnosis-20260922.md)记录了三轮自然短测及两次主动刷盘实验：本轮无漏发、40,000 次写入核对一致，但此前的偶发尖峰尚未复现，未进入两小时验收。

[Rust 压测定时定位](docs/acceptance/acceptance-pacing-diagnosis-20260922.md)进一步确认当前 Windows 上的定时迟到；可选 `-PacingTimer std` 后，两轮发送迟到 P99 降至约 0.9 ms。原有上百毫秒尖峰仍待捕获，不据此宣布验收完成。

[校准后三分钟短测](docs/acceptance/acceptance-calibrated-short-20260922.md)：38,000 请求无漏发或错误，19,000 次写入核对一致；读取 P99 2.525 ms。该轮未出现慢提交条件，旧尖峰仍未定位完成。

[SDK/TCP 故障验证](docs/acceptance/acceptance-tcp-fault-20260922.md)：慢写隔离与三轮请求中断、回滚、重连、同号重试通过；尚未覆盖持续负载中的注入及提交后响应丢失，不代替两小时验收。2026-09-22 评审轮已补齐这两项的测试工具（`read_write_contention.rs` 的响应丢失用例、[持续负载中的单项故障注入](docs/acceptance/acceptance-fault-under-load.md)），真实库运行结果见[评审轮验证结果](docs/acceptance/acceptance-fault-under-load-20260922.md)：响应丢失四轮、卡写一轮、杀连接两轮均按预先规则通过，旧尖峰仍未定位；同时新增读池在用/容量指标与请求三阶段直方图，见[存储指标](docs/dbproxy-metrics.md)。

通用 Outbox Relay 的 Redis 路由、禁用的未来 MQ 声明、离线检查和审计管理命令见[Outbox Relay](docs/outbox-relay.md)与[配置示例](configs/outbox-relay.example.json)。旧配置及旧 Stream 地址保持兼容；新来源不能在所有 worker 升级前启用。

DBProxy使用带`configVersion: 1`的严格JSON保存普通启动参数，默认读取`configs/local.json`，并由`configs/dbproxy.schema.json`提供编辑器提示。`runtime.workerThreads`可以固定Tokio Runtime工作线程数，省略时沿用Tokio按逻辑CPU选择的行为；它与只负责Redis积压消费的`backlog.workers`不是同一个参数。连接串和认证令牌不能写进JSON；配置文件只记录环境变量名，由部署环境注入实际密钥：

```powershell
cargo run -p tiangz-dbproxy-server -- --config configs/local.json
```

未知字段、零worker、零lease、空密钥变量会在建立网络连接前直接报错。每个 DBProxy 实例只配置一个监听地址；部署两个实例时使用两份 JSON，二者共享同一 PostgreSQL 和 Redis 服务。`redisUrlEnv`承载必须保留 AOF 的 backlog/Outbox；可选的`cacheRedisUrlEnv`把快照缓存放到独立、无持久化的 Redis。省略后者时继续复用`redisUrlEnv`，兼容单 Redis 开发环境。多 Endpoint 写在业务客户端配置中，而不是 DBProxy 服务端配置中：第一个地址是首选，后续地址是故障切换候选。

存储后端必须显式选择。正式和恢复测试使用`postgresRedis`；`memory`只用于本地开发与性能隔离，进程退出后数据全部丢失，并且`EnqueueSnapshot`会直接写入内存权威快照，不模拟Redis AOF与异步刷盘：

```json
{
  "runtime": { "workerThreads": 4 },
  "observability": { "listenAddr": "127.0.0.1:9090" },
  "storage": { "backend": "memory", "shards": 16 }
}
```

配置`observability.listenAddr`后，DBProxy在独立HTTP端口提供`/live`、`/ready`、`/dependencies`和Prometheus格式的`/metrics`。真实存储模式只有在 PostgreSQL 与可靠队列 Redis 都可达时才 Ready；独立快照缓存不可达时安全回源 PostgreSQL，并由缓存读写错误与回源指标告警，不把可降级缓存误判为持久依赖。本地Compose会启动Prometheus与Grafana并自动加载Dashboard；指标、告警和部署边界见[可观测性指南](OBSERVABILITY.md)。观测端口不要求业务认证，默认只允许loopback；私网或通配绑定必须显式设置`observability.allowNonLoopback=true`并限制网络来源，直接公网或多播地址被拒绝。禁止经Nginx暴露公网。容器抓取所需设置见[本地部署说明](deploy/local/README.md)。

崩溃诊断（0.7.4 起，默认关闭）：配置`diagnostics.crash.enabled=true`或设置环境变量`TIANGZ_DBPROXY_CRASH_DIAGNOSTICS=on`（环境变量优先）后，panic 时在`diagnostics.crash.directory`（默认`logs/crash`，相对配置文件所在目录）写`crash-dbproxy-<pid>-<UTC时间>.txt`，含版本、线程、消息、位置、回溯和最近日志；Windows 可选`miniDump`写`.dmp`，Linux 可选`coreDump`放开 core 上限（core 位置由宿主机`core_pattern`决定）。报告与转储按`maxReports`/`maxDumps`保留最新的。字段、平台局限、自测入口和安全注意见[崩溃诊断](docs/crash-diagnostics.md)。

仓库提供`configs/perf-memory-4.json`，固定使用4个Runtime工作线程和MemoryStub。该配置只测DBProxy自身的网络、协议、调度、分片锁和事务语义，不把PostgreSQL或Redis性能混入结果。

```text
DBProxy-1: 127.0.0.1:7800 ─┐
                           ├─ 同一 PostgreSQL + 可靠队列 Redis
DBProxy-2: 127.0.0.1:7801 ─┘                    + 可选易失缓存 Redis
客户端: [7800, 7801]
```

两个实例是无状态对等节点，不需要互相同步或 Leader 选举。客户端切换地址时必须复用原 `requestId`/`operationId`，因此“提交成功但响应丢失”不会重复发奖或重复扣物品。

## 开发

索引与回执清理的综合验收见[测试计划](docs/acceptance/acceptance-performance-fault-test-plan.md)、[执行记录](docs/acceptance/acceptance-run-20260922.md)、[定速校准工具](docs/acceptance/acceptance-fixed-rate-probe.md)、[短测尖峰诊断](docs/acceptance/acceptance-stall-diagnosis-20260922.md)、[客户端读写分离补测](docs/acceptance/acceptance-client-split-20260922.md)和[相同连接数与受控阻塞](docs/acceptance/acceptance-equal-connections-20260922.md)。定速测试发生漏发或延迟尖峰时，必须保留失败轮并单列发送等待；不得提高在途上限、丢弃失败轮或以短测代替两小时验收来宣布通过。

**真实数据库测试前先确认环境。** 先完成代码、测试用例及不依赖外部服务的检查，再说明“代码和测试用例已准备好，下一步准备用真实 PG、Redis 测试”，列出所需环境，等待用户确认。用户说“继续”“推进开发”不等于授权下载数据库、安装 Docker、拉取镜像或启动服务。缺少环境时不得自行下载便携版或换用其他版本。确认后按 DP 手册的 PostgreSQL 18.6、Redis 8.8.1 镜像执行；已有明确授权的同一范围无需重复确认。完整约定见[本机测试环境与授权](deploy/local/README.md#测试环境与授权约定)。

`v0.6.0` 标签发布时已统一审查锁文件、版本、协议指纹与完整测试。标签之后继续开发时，`Cargo.toml`、`Cargo.lock`和工作区版本号仍不作为冻结契约；日常修改依赖时允许Cargo重新解析，CI也不使用`--locked`。下一次发布正式Tag前，同样要统一执行锁文件、版本、协议指纹和完整测试审查。

```powershell
cargo test --workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets
npm run test:typescript
```

GitHub Actions 的普通分支和 Pull Request 运行开发门禁，以及独立 PostgreSQL 库的索引结构、批量读取和队列查询回归；推送 `v*` Tag 或发布对应的 GitHub Release 时会自动进入发布验收门，使用 `npm ci`、`cargo ... --locked`，并启动 PostgreSQL/Redis 完成真实存储、网络闭环和故障矩阵测试。发布 Tag 只有在这组测试全部通过后才算验收完成。

同一套完整验收另外每天在主分支跑一次（UTC 18:41，北京时间次日 02:41），也可手动触发，避免问题拖到发版当天才暴露；README 的 nightly acceptance 徽章只反映定时运行，Rust CI 徽章只反映主分支推送。`security` 工作流每周一跑 `cargo audit`，改动 `Cargo.lock` 或 crate 清单时也跑：有漏洞才失败，无人维护与 yank 只作为警告。

本机启动 PostgreSQL 和 Redis：

```powershell
docker compose --env-file deploy/local/.env -f deploy/local/docker-compose.yml up -d
$env:DBPROXY_POSTGRES_URL = "postgres://tiangz:tiangz_dev@127.0.0.1:5432/tiangz"
$env:DBPROXY_REDIS_URL = "redis://:tiangz_dev@127.0.0.1:6379/15"
$env:DBPROXY_TEST_POSTGRES_URL = $env:DBPROXY_POSTGRES_URL
$env:DBPROXY_TEST_ALLOW_SCHEMA_MIGRATION = "1"
$env:DBPROXY_CACHE_REDIS_URL = $env:DBPROXY_REDIS_URL
cargo test -p tiangz-dbproxy-storage --test postgres_redis -- --ignored --nocapture --test-threads=1
```

运行这组直接存储集成测试前先停止本机 DBProxy。测试会主动认领 backlog、缓存修复和 outbox 任务；若业务 worker 同时运行，会消费测试刚写入的任务并造成竞争性假失败。database 15 用于隔离测试数据，执行前仍应确认其中没有需要保留的数据。

缓存修复并发回归使用独立、可丢弃且无业务 worker 的 PostgreSQL 数据库，设置 `DBPROXY_TEST_POSTGRES_URL` 和 `DBPROXY_TEST_ALLOW_SCHEMA_MIGRATION=1` 后执行：

```powershell
cargo test -p tiangz-dbproxy-storage --test cache_repair_concurrency -- --ignored --nocapture --test-threads=1
# 重复请求与回执查询的键顺序（库默认排序规则须不是按字节，如 en_US.utf8，才构成反例）
cargo test -p tiangz-dbproxy-storage --test receipt_key_order -- --ignored --nocapture --test-threads=1
```

该组验证目标合并、实际修复 revision/缺失记录的 ACK、排队顺序、退避/死信保留、过期租约、同名 worker 和删除后重新入队隔离。它不在默认 `cargo test --workspace` 的通过数量中；真实 Redis 缓存读写还需执行上面的 `postgres_redis` 测试。迁移 010 的受控切换要求见[恢复手册](docs/durability-recovery-runbook.md)。

运行故障矩阵。该命令会短暂停止并恢复本机 PostgreSQL/Redis 容器，但不会删除数据卷：

```powershell
powershell -ExecutionPolicy Bypass -File tools/fault_matrix.ps1
```

DBProxy 已启动后，用 100 个模拟玩家执行两小时真实 TCP 故障演练（会按时间表停止、强杀并恢复本机 PostgreSQL/Redis 容器）：

```powershell
cargo build --release --bin dbproxy_fault_soak
powershell -ExecutionPolicy Bypass -File tools/run_fault_soak.ps1
```

正式运行前可用 `-DurationSeconds 120` 做同比压缩预演。完整阶段、断言和结果文件说明见[持久化与故障恢复手册](docs/durability-recovery-runbook.md)，2026-08-27 的 100 玩家正式结果见[两小时故障演练报告](docs/acceptance/fault-soak-report-2026-08-27.md)。

启动本机网络服务：

```powershell
powershell -ExecutionPolicy Bypass -File tools/run_local.ps1
```

默认监听`127.0.0.1:7800`。运行真实网络闭环：

```powershell
powershell -ExecutionPolicy Bypass -File tools/network_smoke.ps1
```

## 业务持久化性能

第二批已改写批量快照读取和队列到期筛选，见[第二批查询验证](docs/acceptance/index-query-validation-20260922.md)。第三批通过迁移 014 改善缓存修复队列的可领取/有效租约积压扫描，记录了新增索引的写入成本和升级维护窗口要求，见[缓存修复验证](docs/acceptance/cache-repair-index-validation-20260922.md)。

2026-09-22 Outbox 后续：已采用少量候选优先、按组查找兜底的领取查询，无新增表或索引；九种积压分布和顺序并发通过实测，成本及剩余限制见[Outbox 查询验证](docs/acceptance/outbox-hybrid-validation-20260922.md)。普通回执保留已通过迁移 015 和独立后台任务实现；2026-09-23 起保留期可配置（`storage.receiptRetentionHours`，默认 24 小时、下限 1 小时），旧回执从升级起再保留一个保留期，见[清理与重试边界](docs/record-deletion-and-receipt-retention.md)。

全库索引清单与首批修复见[索引审查](docs/acceptance/database-index-audit-20260922.md)和[实际验证](docs/acceptance/database-index-validation-20260922.md)。正常启动会检查 **28 张表主键、30 项辅助/唯一索引与 32 个快照分区主键**（包含迁移 `018`–`020` 新增表与索引，详见 [迁移 018–020 与回退限制](docs/migrations-and-downgrade.md)）；已有库也会检查，不只看迁移版本。只读巡检使用已配置的 `DBPROXY_POSTGRES_URL`：

```powershell
cargo run -p tiangz-dbproxy-storage --example check_schema_indexes --locked
```

该命令不建表、不执行迁移、不读取业务记录；发现缺失或错误索引时返回失败。多个租户使用独立数据库时，应分别执行。

登录相关测量须区分保活Actor复用与离线快照加载。先结合PG配置做并发阶梯，不以过载档位作为正常性能；本地工具、复测方法及完整登录尚未覆盖的部分见[登录容量测量](docs/login-capacity-method.md)与[存储阶段对比](docs/acceptance/login-storage-comparison-20260917.md)。

当前4-worker MemoryBackend基线中，100并发拾取事务达到约3.53万次/秒，NPC商店事务约3.84万次/秒；30个领域使用`LoadMultiSnapshot`后，玩家恢复吞吐相对逐条读取提高约12.23倍。完整环境、延迟、并发曲线、结果边界和复现命令见[性能基线](PERFORMANCE.md)。

`dbproxy_business_load`直接经过Rust客户端、TCP协议和DBProxy后端，使用Starter当前的持久化形状：

- `playerDataSingle`：每个玩家领域各发一个`LoadSnapshot`，作为批量读取的对照组。
- `playerDataBatch`：用一个`LoadMultiSnapshot`读取全部玩家领域。
- `playerSaveSingle`：按旧周期Flush路径为每个领域依次发送一个`SaveSnapshot`。
- `playerSaveBatch`：用一个`SaveMultiSnapshot`保存全部玩家领域并逐条推进Revision。
- `pickup`：原子提交`inventory + quest + wallet`三条记录及拾取回执。
- `npcShop`：原子提交`inventory + wallet`两条记录及买卖回执。

它刻意不运行战斗、AOI、怪物死亡或NPC距离检查，因此测到的是DBProxy链路，不是整服玩法吞吐。Payload大小会写入结果，所有写操作都持续推进真实Revision，任何冲突都会计为失败并停止对应虚拟玩家。

```powershell
cargo build --release -p tiangz-dbproxy-server --bin tiangz-dbproxy-server
cargo build --release --bin dbproxy_business_load
$env:DBPROXY_AUTH_TOKEN = "local-perf-token-1234"
./target/release/tiangz-dbproxy-server --config configs/perf-memory-4.json

# 在另一个终端运行。
./target/release/dbproxy_business_load --endpoint 127.0.0.1:7810 --pool-size 32 --players 100 --duration 30

# 模拟30个玩家持久化领域，比较逐条Load和LoadMulti。
./target/release/dbproxy_business_load --endpoint 127.0.0.1:7810 --pool-size 64 --players 100 --duration 30 --domain-count 30 --workloads playerDataSingle,playerDataBatch

# 比较5/10/30领域的逐条Save和SaveMulti；正式结论至少运行三轮。
./target/release/dbproxy_business_load --endpoint 127.0.0.1:7810 --pool-size 32 --players 100 --duration 30 --domain-count 30 --workloads playerSaveSingle,playerSaveBatch
```

正式测试必须保持服务端`runtime.workerThreads`、`storage.shards`、客户端连接池、玩家数、时长和机器环境一致。每种工作负载使用全新DBProxy进程，至少运行三轮，报告`ops/s、p50/p95/p99、失败数、DBProxy CPU/RSS`。该结果是DBProxy自身的性能上界，不代表PostgreSQL容量，也不用于评价数据库选型。

本机开发账号只绑定回环地址：PostgreSQL 用户和数据库都是 `tiangz`，密码是 `tiangz_dev`；Redis 密码也是 `tiangz_dev`。这些凭据只适用于本地开发，不能复制到线上。

## 设计原则

1. DBProxy 只理解记录地址、Schema、Revision 和二进制 Payload，不理解游戏业务字段。
2. 快照写入必须支持重试，重试不能导致重复扣物品、重复发奖励或重复保存。
3. Redis 不是最终一致性的替代品。缓存和持久库的责任、故障恢复顺序必须由适配器明确实现。
4. 普通快照、关键事务和至少一次事件投递使用不同 ACK；同库多记录/交易事务不能被普通批量写入替代。
5. TiangZ 的主工程不直接依赖 DBProxy 的内部模块，只依赖版本化协议或客户端 SDK。
6. 普通Entity可以由TiangZ的`.native`生成版本化Codec和通用Repository；DBProxy仍只维护固定通用表。复杂查询、二级索引和跨玩家事务必须使用专门的领域存储设计。

## TypeScript SDK

SDK以`DbProxyTransport`隔离宿主I/O。业务或框架适配层创建`DbProxyClient`后，只调用版本化SDK；SDK不会生成幂等ID，也不会在失败后偷偷换ID重试。玩家由多个持久化领域组成时，应使用`LoadMulti`一次恢复最多64条快照，避免为每个领域单独产生网络往返。

```ts
import { DbProxyClient, type DbProxyTransport } from "@tiangz/dbproxy-sdk";

const transport: DbProxyTransport = createHostTransport();
const client = new DbProxyClient(transport);
const snapshot = await client.Load({ namespace: "player", key: "1001" });
```

协议版本和SHA-256指纹由`tools/generate_typescript_protocol_lock.mjs`从权威`dbproxy.proto`生成。修改协议后必须同时运行Rust测试和`npm run test:typescript`，禁止手工维护两份指纹。

## 网络边界

当前 v2 协议提供**二十七类 RPC**（14 类基础快照/事务/交易 RPC、7 类 `producer_watermark_v1` 生产者水位线 RPC 与 6 类 `lease_fencing_v1` 租约权威 RPC，对应 `dbproxy.proto` oneof `10`–`36`）：

```text
LoadSnapshot                   读取已提交权威快照
LoadMultiSnapshot              按请求顺序批量读取最多64条权威快照，缺失记录保留空位
SaveSnapshot                   同步写 PostgreSQL（可选 lease_fences），再刷新 Redis；成功才表示本次提交完成
SaveMultiSnapshot              最多64条普通快照按shard并行（可选 lease_fences），逐记录返回revision或错误，不提供原子性
EnqueueSnapshot                写入 Redis AOF backlog；成功只表示已可靠接收，不表示 PostgreSQL 已落库
EnqueueMultiSnapshot           最多64条普通快照一次写入Redis backlog，禁止携带expectedRevision
ApplyTransaction               提交单记录关键事务并保存原始业务结果（可选 lease_fences）
LoadTransaction                按operationId与RecordKey读取已提交事务回执
ApplyMultiTransaction          在一个 PostgreSQL 事务中原子提交多条记录（可选 lease_fences）
LoadMultiTransaction           按operationId和记录集合读取旧多记录事务回执（不查生产者流回执）
CommitRecords                  原子提交多记录快照、不可变追加事实、Outbox和业务回执（可选 lease_fences）
ApplyTradeTransaction          原子提交交易状态、多记录、账本、Outbox和回执
LoadTrade                      读取交易当前版本、状态和不透明Payload
LoadTradeTransaction           按operationId和tradeId读取已提交交易回执
OpenProducerStream             打开/接管生产者流，校验 stream_era 与 owner_epoch
WriteProducerMultiTransaction  在生产者水位线流内提交多记录原子事务（可选 lease_fences）
GetProducerStreamResult        按 (producerId, epoch, seq) 查询生产者流回执
SkipProducerStreamSeq          显式将缺号 seq 占为 SKIPPED 终态
AdvanceProducerWatermark       核对连续终态前缀后以 CAS 推进 retired_through 水位线
SealProducerEpoch              封存当前代次并持久化每代 last_seq 到 dbproxy_producer_sealed_epochs
RotateProducerStreamEra        数据库回档后递增租户 stream_era 隔离旧写入方
AcquireLease                   两段式租约第一阶段：递增资源 epoch 并置为 pending
ActivateLease                  两段式租约第二阶段：同代次条件切换 pending -> active
RenewLease                     校验所有者与代次后按权威时钟续租
ReleaseLease                   校验所有者与代次后释放租约，保留最后 epoch
GetLease                       读取资源当前租约及权威 era/writable/clock
RotateLeaseAuthorityEra        备份恢复后递增租户 authority_era 使全部既有租约失效
```

每条连接先校验`protocol_version + protocol_fingerprint + auth_token`及可选`capabilities` / `required_capabilities`（能力名称为 `producer_watermark_v1`、`lease_fencing_v1`），之后才允许 RPC。帧使用大端四字节长度前缀，默认上限 8 MiB。一条连接可同时有多个在途请求（服务端`server.maxInFlightPerConnection`、客户端`max_in_flight`，默认均为64），同一连接上涉及同一记录、操作或交易的请求按到达顺序执行，其余并发，见[网络协议](docs/network-protocol.md#连接并发和-endpoint)；`DbProxyClientPool::connect`保持读写共享连接的兼容行为，`connect_split`可把读写分到独立连接组，避免慢写和 AOF ACK 阻塞读连接。两种模式都按`RecordKey`或 operation ID 稳定路由。服务端存储连接也按相同原则分片，避免所有玩家共享一个事务锁。

详细错误码、能力协商、ACK语义、Endpoint故障切换和跨记录限制见[网络协议说明](docs/network-protocol.md)；数据库迁移 `018`–`020` 与回退限制见[迁移 018–020 与回退限制](docs/migrations-and-downgrade.md)；独立租约控制面见[LeaseAuthority 运维指南](docs/lease-authority-ops.md)。

`SnapshotFlushQueue`是 DBProxy 进程内的协调器；`RedisSnapshotBacklog`是独立的 Redis AOF 持久积压区。前者随进程消失，后者只有在入队脚本后通过 `WAITAOF` 才返回成功，DBProxy/Redis 重启后可以重新领取。同一时刻的入队按组提交合并为一次写入和一次 `WAITAOF`，并带排队上限和2秒排队期限，过载时快速返回可重试错误；部署配置`backlog.enqueueAck: "memory"`可改为写入Redis内存即确认（Redis崩溃可能丢约1秒已确认入队，默认`"aof"`），见[架构说明](docs/architecture.md#redis-aof-普通快照-backlog)。两者都只适合等级、任务进度、角色位置等允许小范围回退的数据；关键经济事务必须走 PostgreSQL 事务。AOF 和本地数据卷不等于 Redis 多副本高可用。

## 许可证

Apache-2.0，Copyright 2025-2026 郑昕。

SLG联合验收的辅助程序为`cargo build --bin dbproxy_acceptance_probe`：正式protobuf解码、显式缓存/版本栅栏与原子批量读探针，仅供隔离控制器使用，要求`DBPROXY_ACCEPTANCE_ISOLATED=1`。通过stdin/stdout JSON-lines传输，不输出Hello令牌；缓存修改限SLG/acceptance命名空间，连接目标由隔离控制器分配。它不是运维修复命令，不对业务数据运行。编排、覆盖范围及尚未执行项见[SLG权威读取验收](https://github.com/moulo1982Google/TiangZ-Examples/blob/v0.7.3/packages/slg/docs/authoritative-read-acceptance.md)。
