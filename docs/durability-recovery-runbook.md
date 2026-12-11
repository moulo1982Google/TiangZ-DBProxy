# DBProxy 持久化与故障恢复手册

本文覆盖 Redis AOF backlog、PostgreSQL 权威写入、缓存修复队列和 Outbox 的恢复操作。演练只操作本机 `tiangz-dbproxy-postgres` 与 `tiangz-dbproxy-redis` 容器，不删除命名卷，也不启动 Prometheus/Grafana，适合内存有限的笔记本。

## ACK 边界

| API/worker | 成功代表什么 |
| --- | --- |
| `SaveSnapshot` / `ApplyTransaction` / `ApplyMultiTransaction` / `ApplyTradeTransaction` | PostgreSQL 权威事务已经提交；Redis 缓存可以稍后由持久修复队列补齐 |
| `EnqueueSnapshot` / `EnqueueMultiSnapshot` | Redis 已执行入队脚本，并通过 `WAITAOF 1 0 timeout` 确认本机 AOF（默认上限 2000ms，受剩余总预算限制）；尚不代表 PostgreSQL 已提交。部署配置 `backlog.enqueueAck: "memory"` 时不等待 `WAITAOF`，只代表已写入 Redis 内存，Redis 崩溃可能丢失约1秒已确认入队。落库带入队时的防护序号，迟到的旧值不会覆盖已落库的新值 |
| Outbox worker 的 PostgreSQL ACK | 事件已写入 Redis Stream，且本机 Redis AOF 已确认；仍可能至少一次重复投递 |

如果 Redis 未启用 AOF，`WAITAOF` 会返回 Redis 错误；如果已启用但配置的等待期限内没有本机确认，则返回 `RedisAofNotDurable`。两种情况都拒绝可靠 ACK，不会把易失内存写入伪装成持久成功。0.7 的入队与 Outbox 分别配置 AOF/I/O 等待并消费各自原总期限，默认仍为 2 秒/3 秒，详见[可靠 Redis 预算](redis-durability-budget.md)。增加 AOF 等待必须一起评估总预算和 SDK 配置。笔记本轻量模式默认关闭 AOF，因此测试这两个路径时必须使用 `-Aof`。

## 自动恢复机制

### 普通快照 AOF backlog

Redis 保存 Payload、pending 索引和 processing lease。worker 领取后写 PostgreSQL，成功或幂等 Duplicate 才 ACK；失败主动 release，进程崩溃则由 lease 到期回收。同一 `RecordKey` 的新快照会替换旧待处理内容，旧 lease 的 ACK 不能删除新内容。

### 已提交快照的缓存修复

每次 PostgreSQL 权威写入在同一数据库事务内 upsert `dbproxy_cache_repairs`。Redis 快速回写成功后定点 ACK；失败时客户端仍得到 PostgreSQL 已提交结果。合并只提升目标，保留原排队时间、退避、死信和有效租约。worker 按租约领取，读取最新权威快照并做 revision-aware Redis 写入；有效 owner/token 的 ACK 按实际修复 revision 删除已覆盖目标，未覆盖的新目标保留并释放本次租约。权威记录缺失时只 ACK 领取时的精确目标；过期或已被替换的租约不能 ACK/fail。

### PostgreSQL Outbox

交易事务把事件写入 `dbproxy_outbox`。同一 `topic + partition_key` 的交易先取得事务级分区锁，队列只领取该分区最早的未发布事件；前序死信会阻塞后序。worker 使用短租约、`SKIP LOCKED`、指数退避和死信；发布成功但 ACK 丢失会重复投递，消费者必须按 `event_id` 去重。

缓存、backlog worker 与统计连接使用 Redis `ConnectionManager`。入队与 Outbox publisher 则独占写入连接，失败/超时后丢弃，下一次提交重新连接，不在新连接确认旧写入。Backlog 的 AOF 入队、worker lease/ACK 和指标采样使用三条独立连接，某一角色的 `WAITAOF` 或重连不会持有另外两条连接的 mutex。PostgreSQL 分片与维护连接也会在发现旧连接关闭后进行最多 2 秒的有界重连；正在执行的请求仍明确失败，调用方必须用原幂等 ID 重试，下一次请求才使用新连接。这样不会在提交结果未知时由底层偷偷重放写操作。

## 本机演练

先确保 `deploy/local/.env` 存在，然后执行：

```powershell
powershell -ExecutionPolicy Bypass -File tools/local_laptop.ps1 up -Aof
powershell -ExecutionPolicy Bypass -File tools/fault_matrix.ps1
```

`fault_matrix.ps1` 强制使用笔记本覆盖文件、只启动 PostgreSQL/Redis，并设置 AOF 为 `yes`。Redis database 15 专用于该破坏性演练，每次开始会清空；正常开发使用的 database 0 不受影响。测试串行执行，过程中会短暂停止并恢复容器，最后保证二者回到健康状态。

演练覆盖：

1. Redis 停机时读取回源 PostgreSQL；事务提交后缓存失败仍由 durable repair 恢复。
2. PostgreSQL 停机时绝不报告成功写入。
3. 进程内 flush queue 在 PostgreSQL 恢复后重试。
4. Redis AOF backlog 在 PostgreSQL 停机期间保留并在恢复后排空。
5. backlog 已入队数据经过 Redis 整机重启后仍存在，并由原连接管理器重连领取。
6. 新快照替换 processing 中的旧快照时，旧 ACK 不会误删新值。

### 100 玩家两小时连续演练

`run_fault_soak.ps1` 经过真实客户端、TCP 协议和正在运行的 DBProxy，不绕过网络层。默认持续 7200 秒，100 个玩家每秒读取权威快照、每 10 秒执行一次带 revision 和稳定幂等 ID 的事务；可回退快照每 5 秒按协议上限拆成 64+36 两批执行 `EnqueueMultiSnapshot`，交易、账本和 Outbox 按每玩家 10 分钟一笔产生。默认 32 条客户端连接按 24 读 + 8 写拆池，隔离慢写队头阻塞；`PoolSize=1` 时退回共享连接。驱动只保存有界计数器，每分钟输出增量，并跳过故障期间错过的周期而不是在恢复后突发补跑。

先按分区模式启动 PostgreSQL/Redis 和 DBProxy，再执行：

```powershell
cargo build --release --bin dbproxy_fault_soak
powershell -ExecutionPolicy Bypass -File tools/run_fault_soak.ps1
```

正式时间表固定如下；传入 `-DurationSeconds 120` 时会同比压缩，供正式演练前验证编排器：

| 时间 | 动作 | 主要断言 |
| --- | --- | --- |
| 0–10 分钟 | 全部健康 | 建立零错误基线 |
| 10–20 分钟 | Redis 停机 | 读回源 PostgreSQL；权威事务继续提交并产生 durable cache repair |
| 20–30 分钟 | Redis 恢复 | cache repair 与 Outbox 自动排空 |
| 30–40 分钟 | PostgreSQL 停机 | 热缓存继续读；事务不报告成功；快照进入 Redis backlog |
| 40–55 分钟 | PostgreSQL 恢复 | 原幂等 ID 重试，backlog 排空 |
| 55–60 分钟 | PostgreSQL 再停机 | 为 AOF 强杀测试形成确定积压 |
| 60–62 分钟 | `SIGKILL` Redis | 模拟非正常退出，而非优雅停机 |
| 62–70 分钟 | 仅恢复 Redis | 断言强杀前后的 backlog 均非空，验证 AOF 恢复 |
| 70–90 分钟 | 恢复 PostgreSQL | 排空 AOF backlog 并继续负载 |
| 90–95 分钟 | Redis/PostgreSQL 同时停机 | 请求明确失败，驱动保留原事务 ID |
| 95–105 分钟 | 仅恢复 Redis | AOF 缓存读与 backlog 恢复，PostgreSQL 写仍不伪成功 |
| 105–120 分钟 | 全部恢复 | 持续负载、排空并逐玩家最终对账 |

结果写入仓库外层的 `.build-tmp/dbproxy-fault-drill/<timestamp>-<duration>s`：`workload.stdout.log` 是每分钟业务计数和最终对账，`events.jsonl` 是故障时间线，`samples.jsonl` 保存 DBProxy 指标与容器资源快照。脚本用 `finally` 恢复两个容器；成功标准是最终逐玩家对账通过、无缺失快照、无低于已确认 revision 的读取、三个队列归零且 cache repair/Outbox 死信均为零。

2026-08-27 已在本机以 PostgreSQL 18.4、Redis 8.8.1（AOF `everysec`）完成 100 玩家、7,200 秒正式演练。逐玩家最终对账通过，Redis 强杀前后 backlog 均为 100，三个队列最终归零，缓存修复与 Outbox 死信均为 0。完整计数、资源峰值和演练发现见[两小时故障演练报告](acceptance/fault-soak-report-2026-08-27.md)。

演练结束后释放笔记本内存但保留数据卷：

```powershell
powershell -ExecutionPolicy Bypass -File tools/local_laptop.ps1 down
```

## 缓存修复租约升级（迁移 010）

迁移完成不代表新修复队列语义已经生效。所有可能写入或处理该队列的旧版 DBProxy 实例及管理进程退出，并完成升级后，新的退避、死信保留及租约隔离保证才成立。旧业务提交也会执行旧 enqueue SQL，重置失败状态和租约，因此仅升级 worker 不够。

安排受控切换：先停止旧队列写入端、worker 和管理进程，确认在途旧任务已退出，再由新版本执行迁移并启动处理。迁移按原有数据库锁和事务机制执行；现存租约按有效期回收。混版本期间不宣称新保证成立，回退旧 binary 也会失去这些保证。不得在正在进行的固定版本验收窗口中替换版本。

`requested_at` 保留本轮未完成修复的首次入队时间。普通提交只合并最高目标，不重置退避、死信或有效租约；修复成功覆盖目标后删除任务。运维确认根因已修复后，`requeue_dead_letter` 才重置失败计数和可用时间、清理旧租约并分配新 token。全局 `dbproxy_cache_repair_lease_seq` 不随任务删除或清理重置。

> **v0.7.6 -> v0.7.7 升级补充**：禁止 v0.7.6 与 v0.7.7 写入节点混跑同一 Redis backlog 队列。升级前须先停止 v0.7.6 入口并排空服务端 backlog，但**仅排空服务端 backlog 并不足够**：若 v0.7.6 在请求 `A` 落库 PostgreSQL 前已将其合并覆盖在 `B` 之下，Redis 与 `dbproxy_idempotency` 均无 `A` 的记录；若调用方在 v0.7.7 开放入口后重放 `A`，v0.7.7 会将其当作全新无条件写入并覆盖 `B`。因此开放 v0.7.7 入口前必须按调用方区分处理：（1）**有界重试调用方**（如 `DbProxyClient` 在 `request_timeout` 内最多重试一次，默认 5 秒）：停旧入口并排空 backlog 后，还须保持严格大于所有调用方最大 `request_timeout` / 重试截止时间外加时钟/网络余量的静默窗口（例如最大 `request_timeout` 为 5 秒时保持 `>= 30s`），确保所有在途 `A` 尝试已失败终止；（2）**无界/持久化调用方重试队列**（如无限重试失败刷盘的 `SnapshotFlushQueue` 或自定义 TS SDK 重试循环）：仅靠时间等待不会令 `A` 过期，必须在切流前排空/停止调用方 flush 队列，或隔离切流前会话（例如轮换 `server.authTokenEnv` 并从权威状态重启/重新种子化调用方），阻止切流前无回执的 `A` 重放进 v0.7.7。随后再启动 v0.7.7 执行完整窗口幂等回填并开放流量。`storage.cacheEmbeddedRevision` 默认 `false`，仅在全量升级后开启，回滚前须改回 `false` 并等待 TTL 过期或清理 `dbproxy:snapshot-cache:*`。详见 [v0.7.6 -> v0.7.7 升级与回滚步骤](redis-durability-budget.md#v076---v077-升级与回滚步骤)。

## 积压与死信处理

Outbox 死信告警表示该 `(publisher_id, destination, partition_key)` 排序组会持续停止后续投递，直到原事件被处理并完成发布；其他 producer 只有共用这三个值时才同样受阻。同 destination 下其他 partition 不受这一死信阻塞。先 inspect 定位原事件、检查持久路由和 publisher 失败原因，修复根因后通过要求 operator/reason 的审计管理工具重试原 event_id。不得跳过、删除或伪造 published_at 来消除告警。

先观察指标，不要直接删表或删 Redis key：

- backlog：`dbproxy_backlog_pending`、`dbproxy_backlog_processing`、`dbproxy_backlog_oldest_pending_age_seconds`
- cache repair：`dbproxy_cache_repair_pending`、`processing`、`dead_lettered`、`oldest_age_seconds`
- outbox：`dbproxy_outbox_pending`、`processing`、`dead_lettered`、`oldest_age_seconds`

处理顺序：

1. 确认 PostgreSQL、Redis、AOF 和磁盘空间恢复，先阻止故障继续扩大。
2. 检查 `last_error`，区分认证/网络错误、AOF 未启用、Payload 问题和消费者错误。
3. 让自动 worker 处理普通 pending；不要同时人工改 lease 字段。
4. 对已经死信的项目逐条核对，再调用 `requeue_dead_letter` 定点重放。
5. 观察 oldest age 回落到零，并确认 dead-letter 告警消失。

缓存修复任务按 `RecordKey` 合并到最新 target Revision，不会因为 Redis 长时间故障而为同一玩家无限追加行。Outbox 不能这样合并：每个事件都是不可变事实，积压容量必须按事件产生速率、允许故障时长和 Redis Stream 保留策略单独规划。

`dbproxy_snapshots` 的 32 个库内 HASH 分区不改变本手册的恢复语义；DBProxy 始终通过父表读写。历史归档、其他表分区和物理分库不在本次恢复手册范围内。
