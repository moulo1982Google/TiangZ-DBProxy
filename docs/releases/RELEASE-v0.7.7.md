# v0.7.7

DBProxy 单独发布（GitHub Release，不上架 npm/crates.io）。之前的标签与附件保持不变。本版收口 `v0.7.6` 全仓审计 P0/P1/P2 修复与多轮复审改动，覆盖服务端、存储、Rust 客户端与 TypeScript SDK；wire 协议格式、协议指纹与数据库迁移均不变（仍为迁移 017）。

## 内容

### Redis Backlog 幂等去重与排序加固

- 按 `request_id` 维护两阶段（`P:` 预留序号 / `C:` 提交完成）去重指纹，新增配置 `backlog.requestRetentionMs`（默认 `3600000` ms，取值 `enqueueTimeoutMs..=86400000`），防止延迟重试覆盖已提交或更新的快照。
- 启动时按 `(recorded_at, request_id)` 游标以每页 4 MiB 字节预算完整扫描整个 `request_retention` 窗口内的 PostgreSQL `dbproxy_idempotency` 表（无静默条数截断），仅向 Redis 回填 40 字符 SHA-1 指纹（`C:<fp>:0`），不传输快照载荷；对从 v0.7.6 升级遗留的缺少 `request_key` 条目在覆盖或领取时自动补齐指纹。
- 热点键队列改用 `ZADD ... NX` 保留先到序号并按批内顺序返回逐条入队结果。

### 输入契约校验与单条故障隔离

- 全链路（core、protocol、storage、`memory_backend`、TypeScript SDK）统一拒绝持久化文本字段中的 NUL 字节及超过 `i64::MAX` 的时间戳、版本号与 schema 版本。
- PostgreSQL 批量落库遇到 `22xxx` 数据异常时自动降级为单条归因并投入有界隔离队列，不再因单条异常数据阻塞整批健康写入。

### 存储、缓存与 Outbox 加固

- `load_multi_receipt` 合并为单 CTE MVCC 快照读，避免多表多次查询之间的读偏斜；修复 `Duplicate` 回读降级与 `load_multi` 重复键顺序处理。
- 新增配置 `storage.cacheEmbeddedRevision`（默认 `false`）；开启后在缓存快照值内嵌 revision 前缀，在 `:revision` 旁路键被独立淘汰时仍保留版本防护，读取端同时兼容新旧两种编码格式。
- 半开熔断与缓存刷新改用 RAII Guard 并去除外层 Redis 互斥锁；Outbox 发布按已启用的 publisher 范围领取，Redis pipeline 逐条隔离错误并使用五字段租约护栏批量 ACK。

### 服务端、运行期边界与可观测性加固

- RPC `accept` 将底层 I/O / OS 错误分类为立即重试、短暂退避与永久错误，遇到永久错误时触发服务端优雅排空而非无限自旋。
- 后台 worker 异常退出触发进程监督停机；超帧响应降级为错误包返回而不断开连接；认证前 `ClientHello` 限制为 4 KiB、`server.maxFrameBytes` / `server.maxPayloadBytes` 增加 64 MiB 上限并前置校验批量请求上限。
- 可观测性 HTTP 服务增加并发连接上限、读写超时与优雅排空；环境变量名校验报错脱敏，禁止回显凭据内容。

### Rust 客户端与 TypeScript SDK 修复

- **Rust 客户端**：多节点持久化两候选游标轮换并按剩余请求预算切分超时；发帧前校验长度并维护单调帧计数活性；在重连前记录 `first_may_have_sent`，并按穷尽请求分类仅对“首次可能已发送的写请求”将备用节点执行前拒绝（含握手拒绝、`InvalidRequest`）或畸形响应（`UnexpectedResponse`）回退为首次连接错误（保留结果未知语义），只读请求与首次未发送请求直接返回备用节点的明确拒绝；`SnapshotFlushQueue` 改为先窥视后出队的取消安全实现并增加有界容量上限。
- **TypeScript SDK**：Node `Buffer` / `Uint8Array` 在延迟发送、重试与返回边界统一做防御性深拷贝；`ApplyTradeTransaction` 键与标识按确定性 UTF-8 字节序比较；拒绝孤立 UTF-16 代理项，支持合法增补字符；补齐响应身份、`Save` / `SaveMulti` 的 disposition 及期望版本号递增校验。

### Windows 崩溃诊断与工程/依赖加固

- Windows 崩溃转储改为自有静态副本深拷贝（消除 120 秒超时下的栈指针悬空风险）并增加进程级 `dbghelp` 串行锁。
- 全仓启用 `[workspace.lints]`（禁止 `await_holding_lock` 与 `unused_must_use`）；`Cargo.lock` 升级 `form_urlencoded`（1.2.2 -> 1.2.3）、`rustix`（1.1.4 -> 1.1.6）、`tokio`（1.53.1 -> 1.54.1）、`url`（2.5.8 -> 2.5.9）。
- `security.yml` 补齐 PR 触发与 `npm audit` 检查；`coverage.yml` 固定 Node `24.21.0` 以规避上游 Node `24.22.3` 的 `ERR_SOURCE_MAP_CORRUPT` 回归。

## 兼容、升级与回滚

- **协议与客户端兼容**：wire 协议格式、协议指纹与数据库迁移均无变化（仍为迁移 017）。旧客户端（0.7.0–0.7.6）可继续连接 0.7.7 服务端；如需获得客户端备用节点语义修正及 TypeScript SDK 校验修复，请将客户端与 `@tiangz/dbproxy-sdk` 升级至 `0.7.7`。
- **配置兼容**：新增配置均有向后兼容默认值（`storage.cacheEmbeddedRevision = false`、`backlog.requestRetentionMs = 3600000`），老配置文件可直接使用；`server.maxFrameBytes` / `server.maxPayloadBytes` 上限均为 64 MiB。
- **Backlog 受控切流（禁止 v0.7.6 与 v0.7.7 混跑同一 Redis backlog 队列）**：升级前须先停止所有 v0.7.6 入口流量并等待 backlog 排空，随后按调用方重试模式完成切流隔离（有界重试调用方保持严格大于最大 `request_timeout` / 重试截止时间并留出余量的静默等待窗口；无界或持久化重试队列须先排空/停止或轮换凭据隔离切流前会话），再启动 v0.7.7 完成启动幂等回填并开放入口流量。详见 `docs/redis-durability-budget.md` 与 `docs/durability-recovery-runbook.md`。
- **`storage.cacheEmbeddedRevision` 切换与回滚**：过渡版本默认 `false`；全部 DBProxy 节点升级至 v0.7.7+ 后方可设为 `true`；若需把任意节点回滚至 v0.7.6，必须先在所有 v0.7.7 节点将 `storage.cacheEmbeddedRevision` 改回 `false`，并等待缓存 TTL 自然过期或主动清理 `dbproxy:snapshot-cache:*` 后再降级。

## 验证记录

- **本地代码与容器实测**：`cargo metadata --locked`、`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --locked -- -D warnings`、工作区全量单测、TypeScript SDK 35 项测试全部通过；本地独立容器 PostgreSQL 18.6 + Redis 8.8.1 执行全量 `--ignored` 集成测试与故障矩阵（`fault_matrix`）共 83/83 通过。
- **PR CI 回归**：PR #10 上 GitHub Linux CI（格式/测试/Clippy、PostgreSQL 全库索引回归、Rust 覆盖率含真库与进程验收、TypeScript SDK 覆盖率、依赖公告审计 `cargo audit` + `npm audit`）全部通过。
- **未验证项**：尚未在私有业务栈或长稳压测环境完成 v0.7.7 复验，发布后按 `POST-RELEASE-TEST-PLAN.md` 推进。
