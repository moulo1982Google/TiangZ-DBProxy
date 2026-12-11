# 记录删除与幂等回执保留期（设计稿）

> **合并说明（2026-10-08，DBProxy 0.7.1）**：本设计稿写于 2026-09-21。其中“设计二：幂等回执保留期”已由验收分支按另一方案实现并随 0.7.1 合入，见文末附录；实际迁移编号为 **013**（查询索引）、**014**（缓存修复领取索引）、**015**（回执保留期 `recorded_at` 与索引）。本文中规划的“迁移 13 / 迁移 14”编号已被占用，“设计一：记录删除”若实施须使用下一个空闲编号。实现与本稿不一致处以附录和代码为准。

状态：设计稿，待评审，未实现。涉及迁移 13、14 和一次协议指纹变更。

0.7 已单独实现[只读容量观测](capacity-observation.md)，只提供现有表的估算、字节与显式服务器时间扫描；不实现本稿的删除、TTL、墓碑或迁移，不能据观测结果自动清理回执。

## 1. 为什么做

**删除**：协议里只有 Save、Load、Enqueue、Transaction、Trade、CommitRecords，没有删除。删角色、过期邮件、解散公会，业务只能写一个空载荷占位：记录永远留在 `dbproxy_snapshots` 和缓存里，读取方分不清"空"和"不存在"，也做不了合规删除。

**回执保留期**：每一次快照写入（Save、SaveMulti 的每一项、排队写的每次落库）都会在 `dbproxy_idempotency` 留一行回执，内含完整载荷副本，而且永不删除。2026-09-20 写法长稳库（`dbproxy_write_modes_soak`）的只读实测：

| 表 | 行数 | 大小 |
| --- | ---: | ---: |
| `dbproxy_snapshots`（活数据） | 2,000 | 2.2 MB |
| `dbproxy_idempotency`（回执） | 60,369 | 19 MB |
| `dbproxy_multi_transactions` + records | 31,952 | 25 MB |
| `dbproxy_operation_claims` | 31,952 | 4.2 MB |

回执行数约等于该轮确认的普通写 28,522 + 排队写 32,755，即**每次确认的写入一行**。该轮载荷平均只有 8 字节，每行仍约 330 字节（主键索引与行头）；载荷越大，每行越接近"载荷 + 330 字节"。按 500 玩家、每人每分钟一次普通写加一次排队写估算，每天新增约 144 万行：8 字节载荷约 475 MB/天，1 KB 载荷约 1.9 GB/天，且只增不减。

## 2. 现状中与本设计相关的事实

- 快照表主键 `(namespace, record_key)`，按它做 32 个 HASH 分区；列有 `revision`、`payload`、`updated_at_unix_ms`（**客户端提供**，不一定是墙钟：`GlobalIdRangeAllocator` 用它编码号段时间）以及迁移 12 的 `queued_sequence`。
- 一条记录只允许一种写法（直接写 / 排队写 / 事务写），见 TiangZ 业务开发手册"持久化写法标记"。
- 直接写 `save_snapshot_in_transaction`：先插回执占位（`revision = 0`），再做 `expected_revision` 条件 UPDATE 或首次 INSERT，成功后把回执的 `revision` 改成新版本；回执比较内容包括载荷、schema、expected、updated_at。
- 排队写：Redis 里每条记录只保留最新条目（按记录合并），条目格式 `\0Q1:<序号>:<bincode>`；落库走 `save_fenced_snapshot`，序号更大才覆盖。
- 事务写（ApplyMultiTransaction / CommitRecords / Trade）：`expected_revision` 必填，0 表示创建；回执写在 `dbproxy_multi_transactions` 等表，且可以通过 `LoadTransaction` / `LoadMultiTransaction` **被业务查询**，用于判定结果未知的操作是否已生效。
- 缓存（Redis）每条记录四个键：数据、版本、fresh-until、negative。数据写入脚本按版本比较，旧版本不能覆盖新版本。负缓存脚本在带版本调用时会**连版本键一起删掉**；缓存修复发现 PG 没有记录时调用 `delete` 删四个键。
- 协议兼容：服务端精确接受当前指纹和一组已知旧指纹；新客户端只连接指纹完全一致的服务端。升级顺序是服务端先行。

## 3. 设计一：记录删除

### 3.1 核心决定：删除是写一个墓碑版本，不是物理删行

删除把记录改成"墓碑"：`revision + 1`，载荷清空，`deleted_at` 置为 PostgreSQL 当前时间。行本身保留，过保留期后再由后台回收（3.7）。

为什么不直接 `DELETE`：现有的正确性机制都依赖"同一记录的版本号单调递增"。

- 缓存按版本比较：删行后若重建从 revision 1 开始，删除前还在路上的 revision 5 缓存回写会压过重建后的新数据。
- 读取的 `min_revision` 栅栏：删行让版本号倒退，栅栏失效。
- 排队写防护序号存在行上：删行即丢掉序号，迟到的旧排队写会把记录"复活"。
- CAS 的 ABA：旧请求携带 `expected_revision = 3`，重建后的新记录恰好也走到 3，旧载荷就会被接受。

墓碑保住了版本号和防护序号，上述机制不用改就继续成立。

### 3.2 对外语义：客户端眼里墓碑就是"不存在"

对客户端来说墓碑和从未存在完全一样，内部版本号照常单调递增：

| 操作 | 记录存活（版本 N） | 墓碑（内部版本 N） | 从未存在 |
| --- | --- | --- | --- |
| Load / LoadMulti | 返回快照 | **返回不存在** | 返回不存在 |
| Save，expected 不填（盲写） | 写入，版本 N+1 | 重建，版本 N+1 | 创建，版本 1 |
| Save，expected = 0 | 冲突，actual N | **重建，版本 N+1** | 创建，版本 1 |
| Save，expected = K > 0 | K = N 则写入 | 冲突，**actual 0** | 冲突，actual 0 |
| Delete，expected 不填 | 删除，返回 N+1 | 空操作，返回 N | 空操作，返回 0 |
| Delete，expected = K > 0 | K = N 则删除 | 冲突，actual 0 | 冲突，actual 0 |
| Delete，expected = 0 | 请求无效 | 请求无效 | 请求无效 |

要点：

- "不存在就用 expected 0 创建"这一现有业务写法在删除后仍然成立，不需要业务知道墓碑。
- 重建后返回的版本号会从 0 直接跳到 N+1。客户端本来就应该把版本号当作不透明、单调递增的令牌；实现时要逐一检查宿主和 SDK 有没有"创建后版本必为 1"的假设（初查只在 `LocationDirectory` 找到一处 `revision: 1n`，看起来是本地结构，实现时核实）。
- 删除返回墓碑的内部版本号，调用方拿它作 `min_revision`，就能做到"读到我自己的删除"。

### 3.3 协议

不新增 RPC，在已有写入消息上加一个布尔字段：

```proto
message SaveSnapshotRequest {
  ...
  bool delete_record = 8;   // true：写墓碑；payload 必须为空
}
message TransactionalRecordWrite {
  ...
  bool delete_record = 7;   // 同上；expected_revision 必须 > 0
}
message ServerHello {
  ...
  bool supports_record_delete = 6;
}
```

- 因为 `EnqueueSnapshotRequest`、`SaveMultiSnapshotRequest`、`EnqueueMultiSnapshotRequest` 都内嵌 `SaveSnapshotRequest`，直接写、批量写、排队写一次就全部具备删除能力。
- `TransactionalRecordWrite` 同时被 ApplyMultiTransaction 和 CommitRecords 使用，两者都支持删除；**ApplyTransaction（单记录）和 Trade 收到 `delete_record = true` 一律返回 `INVALID_REQUEST`，不能静默当作普通写**。
- 校验：`delete_record = true` 且载荷非空、或 `expected_revision = 0`，返回 `INVALID_REQUEST`。
- 字段名不用 `delete`，避开部分语言的关键字。
- 指纹变化：把当前指纹登记为 `PRE_DELETE_PROTOCOL_FINGERPRINT_V2`，与既有旧指纹一样精确接受。旧客户端从不发送该字段，行为不变。

为什么加字段而不是新 RPC：CommitRecords 单独开 RPC，是为了防止旧服务端静默丢弃事务效果。这里有两层防护：新客户端只连接指纹完全一致的服务端，旧服务端根本收不到带删除字段的请求；`supports_record_delete` 再兜一层，客户端可据此拒绝调用。

### 3.4 存储（迁移 14）

```sql
ALTER TABLE dbproxy_snapshots ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS dbproxy_snapshots_tombstones
    ON dbproxy_snapshots (deleted_at) WHERE deleted_at IS NOT NULL;   -- 分区父表建索引会同步到各分区

ALTER TABLE dbproxy_idempotency ADD COLUMN IF NOT EXISTS delete_record BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE dbproxy_multi_transaction_records ADD COLUMN IF NOT EXISTS delete_record BOOLEAN NOT NULL DEFAULT false;
```

加的都是可空列或常量默认值，PostgreSQL 不会重写表；旧版本服务端的 SQL 不读这些列，迁移本身对旧版本兼容（混跑的限制见 3.8）。

SQL 改动的统一规则（`lib.rs` 7 处写快照、8 处读快照，`trade.rs` 1 处读）：

1. **有效版本**：CAS 比较一律改用 `CASE WHEN deleted_at IS NULL THEN revision ELSE 0 END`，冲突时报告的 actual 也用它。
2. **新版本**：一律用行内的 `revision + 1`，不再由调用方预先计算 `expected + 1`。事务写 `persist_transactional_snapshot` 当前传入预先算好的版本，并用 `EXCLUDED.revision` 写入，这里要改成以数据库返回的版本为准，回执和缓存修复目标也跟着用返回值。这是本设计改动风险最高的一处。
3. **普通写清墓碑**：所有写活数据的语句都置 `deleted_at = NULL`（即重建）。
4. **读取过滤**：Load / LoadMulti / 缓存回源遇到 `deleted_at IS NOT NULL` 一律视为不存在，但把内部版本带给缓存层（3.6）。
5. 直接删除：

```sql
UPDATE dbproxy_snapshots
SET revision = revision + 1, payload = '', deleted_at = now(),
    schema_name = $3, schema_version = $4, updated_at_unix_ms = $5
WHERE namespace = $1 AND record_key = $2
  AND deleted_at IS NULL
  AND ($6::BIGINT IS NULL OR revision = $6)
RETURNING revision
```

没有命中时按 3.2 的表处理：盲删返回当前内部版本（不存在为 0）；CAS 删返回冲突 actual 0。回执照常占位、比较，比较内容加上 `delete_record`，因此同一 `request_id` 不能一次是写、一次是删。

### 3.5 三种写法各自怎么删

删除沿用记录本身的写法，"一条记录只允许一种写法"的规则不变。

**直接写的记录**：`SaveSnapshot(delete_record = true)`，推荐带 `expected_revision`（仓库层默认使用已加载实体的版本）。

**排队写的记录**：`EnqueueSnapshot(delete_record = true)`，走同一条积压队列：

- 条目格式升级为 `\0Q2:<序号>:<bincode>`，bincode 结构多一个删除标志；解码继续接受旧格式和 `Q1`。只有删除条目写成 `Q2`，普通排队写仍写 `Q1`，降低回滚面。
- 按记录合并天然正确：先写后删 → 最终是删；先删后写 → 最终是重建。
- 落库用带防护序号的墓碑 UPSERT：记录不存在时**也插入一行墓碑**。这行墓碑承载防护序号，才能把之后迟到的旧排队写挡掉；不插墓碑的话，旧值会把记录复活。

```sql
INSERT INTO dbproxy_snapshots (..., revision, payload, deleted_at, queued_sequence)
VALUES (..., 1, '', now(), $seq)
ON CONFLICT (namespace, record_key) DO UPDATE
SET revision = dbproxy_snapshots.revision + 1, payload = '', deleted_at = now(),
    queued_sequence = EXCLUDED.queued_sequence
WHERE dbproxy_snapshots.queued_sequence IS NULL
   OR dbproxy_snapshots.queued_sequence < EXCLUDED.queued_sequence
RETURNING revision
```

**事务写的记录**：在 CommitRecords / ApplyMultiTransaction 的 `writes` 里放 `delete_record = true` 的一项，例如删角色时在同一事务里改账号的角色列表。事务写本来就要求 `expected_revision`，因此事务删除总是 CAS。

### 3.6 缓存

墓碑在缓存里用**版本键 + 墓碑标记**表示，不能走现有的负缓存路径：

- 数据键写入固定的墓碑标记，版本键写入墓碑的内部版本，沿用 `REVISION_AWARE_CACHE_PUT_SCRIPT`，脚本本身不用改。这样删除前还在路上的旧版本回写会被版本比较挡掉。
- 读取命中墓碑标记时按"不存在"返回，计入 negative 命中指标。
- **不能**用 `NEGATIVE_CACHE_PUT_SCRIPT` 表示删除：它会删掉版本键，丢了版本下限，旧回写就能写进来。
- 缓存修复从 PG 读到墓碑时写墓碑标记，而不是调用 `delete`；只有 PG 真的没有这行（墓碑已被回收）时才维持现有的 `delete` 行为。

### 3.7 墓碑回收

墓碑行很小，但删邮件这类场景量大，需要回收：

- 挂在现有后台维护连接上，每个维护周期删一批：`deleted_at < now() - 墓碑保留期`，每批上限（默认 1,000 行），批间让出。时间一律用 PostgreSQL 的 `now()`，不受各 DBProxy 节点时钟偏差影响。
- 多个 DBProxy 实例用 `pg_try_advisory_xact_lock`（独立 scope）保证同一时刻只有一个实例在回收。
- **暂停条件**：排队积压最老条目的年龄超过墓碑保留期的 1/4 时暂停回收并告警。长时间积压里可能有比墓碑更老的排队写，墓碑一删它就能复活记录。
- 墓碑保留期默认 30 天，启动校验**必须不小于回执保留期**。回收后该记录的版本号会从 1 重新开始；只要超过保留期的旧请求不再重放（第 4 节的契约），就不会出现 ABA。

### 3.8 升级与回滚

- **全部 DBProxy 实例升级完成之前，不得升级会调用删除的客户端。** 旧服务端不认识墓碑：读取时会把墓碑当成载荷为空的活记录返回；写入时会更新墓碑却不清 `deleted_at`，客户端以为写成功，记录其实仍是"已删除"。新客户端只连指纹一致的实例，这一点天然成立；但旧客户端经旧实例读写同一数据库的窗口必须为零，所以要求先完成全部实例替换，再放开删除。
- 一旦库里出现墓碑或积压里出现 `Q2` 条目，就**不能回滚**到不认识它们的版本。回滚前必须确认：积压排空，且墓碑回收完毕或已人工处理。

## 4. 设计二：幂等回执保留期

### 4.1 范围：只清快照写回执

| 表 | 本设计 | 原因 |
| --- | --- | --- |
| `dbproxy_idempotency` | **清理** | 纯去重用，没有查询接口；增长最快 |
| `dbproxy_transactions`、`dbproxy_multi_transactions`(+records)、交易操作表 | 不动 | `LoadTransaction` 等接口允许业务事后查询操作是否生效；删掉会让"已生效"变成"查无此操作"，业务可能重做扣费 |
| `dbproxy_operation_claims` | 不动 | 全局操作号注册表，Outbox 外键引用 |
| 账本、Outbox、追加事实、事务效果 | 不动 | 业务事实，归档属于路线图里另一项 |

### 4.2 安全窗口论证

回执只在"同一 `request_id` 被再次提交"时起作用。重放来源和时长：

1. 客户端在结果未知时重试：`VersionedEntityRepository` 在进程内按原请求重试，进程退出即放弃，窗口是分钟到小时级（存储故障期间）。
2. 排队写的积压重新落库：窗口等于积压年龄（PG 故障时长）。这类写入同时受防护序号保护，即使回执已被清掉，重复落库也是空操作。
3. 业务持久化操作号、重启后重试：只发生在事务类操作上，其回执不在本次清理范围。

回执过期后才到达的重放：

| 写入类型 | 结果 |
| --- | --- |
| CAS 写 / CAS 删 | 版本已前进，返回冲突，安全 |
| 排队写 / 排队删 | 防护序号挡掉，安全 |
| 盲写 / 盲删 | **按新请求执行**：可能用旧值覆盖新数据，或删掉重建后的记录 |

盲写这一行是所有幂等键系统的共同契约：幂等键有有效期，重试必须在有效期内完成。据此规定：**同一 `request_id` 的重试必须在回执保留期内完成。** 默认 7 天，比已知的重放窗口长两到三个数量级。

曾考虑用"拒绝 `updated_at_unix_ms` 过旧的请求"来兜底，已放弃：该字段由客户端提供，不保证是墙钟（号段分配器就把它当编码时间用），拿它判断请求年龄会误伤正常写入。

### 4.3 存储（迁移 13）

```sql
-- 分两步加列：带 clock_timestamp() 默认值直接 ADD COLUMN 会整表重写并长时间持锁。
ALTER TABLE dbproxy_idempotency ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ;
ALTER TABLE dbproxy_idempotency ALTER COLUMN created_at SET DEFAULT clock_timestamp();
CREATE INDEX IF NOT EXISTS dbproxy_idempotency_created_at
    ON dbproxy_idempotency (created_at) WHERE created_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS dbproxy_idempotency_legacy
    ON dbproxy_idempotency (request_id) WHERE created_at IS NULL;
```

迁移前已有的行 `created_at` 为空，视为"迁移 13 的 `applied_at`"时刻创建（从 `dbproxy_schema_migrations` 读），到期后按第二个部分索引分批清掉。空值集合只减不增，清完后该索引可在后续迁移中删除。

一般的 `CREATE INDEX` 会阻塞写入。开发库可以直接建；生产库若表已很大，运维先用 `CREATE INDEX CONCURRENTLY` 手工建好同名索引，迁移里的 `IF NOT EXISTS` 就会跳过。

### 4.4 清理任务

- 与墓碑回收共用后台维护连接和单实例 advisory lock，互不重叠。
- 每批：

```sql
DELETE FROM dbproxy_idempotency
WHERE request_id IN (
    SELECT request_id FROM dbproxy_idempotency
    WHERE created_at < now() - make_interval(secs => $1)
      AND revision <> 0
    ORDER BY created_at
    LIMIT $2
    FOR UPDATE SKIP LOCKED)
```

- 条件 `revision <> 0`：`revision = 0` 是正在进行中的占位，不会存活超过一个事务；这是防御性条件。
- 暂停条件同 3.7：排队积压最老条目年龄超过回执保留期的 1/4 时暂停并告警。
- 删除速率上限（默认每周期 10 批 × 1,000 行），避免与业务写争用 WAL 和 I/O；积累很久的库第一次开启时，按这个速度逐步清完。

### 4.5 配置

```json
"retention": {
  "idempotencyReceiptSeconds": 604800,
  "tombstoneSeconds": 2592000,
  "purgeBatchSize": 1000,
  "purgeBatchesPerCycle": 10
}
```

启动校验：回执保留期不小于 1 天；墓碑保留期不小于回执保留期；批大小 1..10,000。未知字段按现有规则直接报错。设为 0 表示关闭对应清理（显式选择，不是默认）。

### 4.6 指标与告警

- `dbproxy_retention_purged_total{kind="receipt"|"tombstone"}`
- `dbproxy_retention_oldest_age_seconds{kind}`：最老未清行的年龄。超过保留期 × 1.5 告警，表示清理跟不上或被暂停。
- `dbproxy_retention_paused{reason="backlog_age"}`
- 删除请求沿用现有 RPC 指标，按 `delete` 维度计数。

## 5. 测试计划

- **单元 / 内存后端**：3.2 表格逐格一个用例；MemoryBackend 与 PostgreSQL 行为一致（沿用现有对照测试方式）。
- **真实 PG/Redis**（`postgres_redis`、`postgres_redis_network`）：
  - 删除后重建版本号单调；旧版本缓存回写不能覆盖墓碑；`min_revision` 栅栏跨删除有效。
  - 排队写：写 → 删 → 迟到的旧写（伪造更小序号）必须被挡；删除不存在的记录也要留下带序号的墓碑。
  - 事务删除与另一记录更新原子提交，失败整体回滚；重试同一操作号返回同一结果；把删改成写重试，返回幂等冲突。
  - ApplyTransaction / Trade 收到删除字段返回 `INVALID_REQUEST`。
  - 回执清理：按时间删除；进行中的占位不被删；积压超龄时暂停；迁移前旧行按 `applied_at` 到期；两个实例并发只有一个在清。
  - 墓碑回收后重建从 1 开始，且缓存里无残留。
- **故障矩阵**：在已有 Redis/PG 故障窗口里混入删除与重建，最终对账把"已确认删除的记录读到了数据"和"已确认写入的记录读不到"都算违例。
- **写法长稳**：`soak:write-modes` 为三种写法各加一定比例的删除与重建，账本记录删除确认，最终 PostgreSQL 对账覆盖墓碑。
- **协议**：新旧指纹握手矩阵；新客户端连旧服务端被拒。

## 6. 实施顺序

1. **回执保留期**（迁移 13 + 清理任务 + 配置 + 指标）。与删除无依赖、改动小，而且表每天都在长，先做。
2. **删除，直接写路径**（迁移 14、协议字段与指纹、有效版本 SQL 改造、缓存墓碑、Load 过滤、MemoryBackend、Rust 客户端、TypeScript SDK）。
3. **删除，排队写路径**（`Q2` 条目、防护墓碑 UPSERT）。
4. **删除，事务写路径**（`persist_transactional_snapshot` 改为以数据库返回版本为准，是风险最高的一步）。
5. **墓碑回收**。
6. TiangZ 宿主与仓库层 API（另起设计，依赖 2–4）。

每一步单独合并、单独过完整验收；第 2–4 步都完成之前，`supports_record_delete` 保持 false，客户端不暴露删除。

## 7. 明确不做

- 按前缀或 namespace 批量删除。
- 软删除 / 撤销删除：墓碑清空载荷。回档类需求留给以后的"历史版本"功能。
- 事务类回执、账本、Outbox 的保留期与归档。
- 回执改存载荷摘要：实测小载荷时每行开销主要在索引和行头，行数才是问题，按时间清理已经解决；等出现大载荷证据再考虑。
- 跳过排队写的回执：防护序号理论上已经能挡住重复落库，但回执目前还承担着"同一请求号并发去重"的作用，去掉要单独论证，本次不动。

## 8. 待拍板

1. **删除后是否保留旧载荷？** 建议清空。保留便于客服恢复，但做不了合规删除，而且会让"删除"变成隐形存储。
2. **回执清理默认开启 7 天，还是默认关闭？** 建议默认开启：已知重放窗口是分钟到小时级，7 天余量足够，而且不开的话表会无限增长。
3. **墓碑保留期默认 30 天**，是否合适。
4. **第一版是否包含事务内删除（第 4 步）？** 建议包含：删角色要和账号索引原子更新，没有它业务只能自己拼两次写入，重新引入半成功状态。

---

## 附录：已实现的普通回执保留期（验收分支实现说明，2026-09-23）

以下为验收分支 `acceptance/index-retention-p08-20260923` 中的实现说明原文，随 DBProxy 0.7.1 合入主线。


> **2026-09-23 变更**：保留期从写死的 7 天改为配置项 `storage.receiptRetentionHours`，**默认 24 小时，取值 1–8760 小时**（下限 1 小时，上限一年只防误配）。清理语句改为绑定参数，不再写死 168 小时。理由与测算见“保留期如何选择”一节。下文 2026-09-22 的验证数字是在 168 小时规则下得到的历史证据，机制不变。

2026-09-22：已实现 PostgreSQL 普通快照回执清理，迁移 **015 receipt-retention**。只清理 `dbproxy_idempotency`，不删除快照记录，不清理单记录事务、多记录事务及其 records、交易回执、账本、追加事实、Outbox 或 operation_claims。本轮不新增记录删除接口。

### 对调用方的约定

- 普通回执至少保留配置的时长（默认 24 小时）。计时使用 PostgreSQL 首次插入回执语句的时间 `recorded_at`，不使用业务传来的 `updated_at_unix_ms`，也不因重试而续期。
- 恰好到达保留时长不清理，只有严格早于截止时间才进入清理。后台停机、积压或行锁可能让回执保留更久，因此这不是精确到秒的删除期限。
- 保留期间，重试仍必须使用原请求号和相同内容。事务回执的规则没有改变。
- **普通回执被清理后，同一个请求号可能被当作新请求处理。** 带 expected_revision 的写入仍受版本检查保护，可能返回版本冲突；不带版本检查的旧请求可能再次写入并增加 revision。调用方不能把普通回执当成永久去重或永久业务凭证，也不能把“清掉回执”理解为撤销原来的写入。
- SaveSnapshot、SaveMultiSnapshot 中的普通保存，以及普通排队保存最终落库的回执使用这张表。Redis backlog 的持久 fence 和快照数据不会随回执删除。MemoryBackend 没有数据库清理任务，不是这套磁盘保留策略的实现。

### 时间与索引

迁移 015 新增 `recorded_at TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp()`，并建立 `(recorded_at, request_id)` 索引。稳定默认值给旧回执统一赋予迁移时刻，升级后旧数据仍有完整一个保留期的宽限，不拿旧业务时间批量判断过期。索引加入启动结构检查和只读巡检。

迁移沿用已有事务迁移机制。建索引需要扫描旧表，并可能阻塞写入；大库必须安排维护窗口。新增索引也有磁盘和写入维护成本，不能称为零成本。当前检查覆盖 18 张表主键、17 项辅助索引和 32 个快照分区主键。

### 后台清理

正式 PG 服务在每个进程内为每个租户数据库增加一条独立清理连接和一个后台任务，不占用请求分片或现有队列连接。部署连接预算按“每实例每租户一条”累加：两个实例连接同一租户库时就有两条清理连接、两个清理任务同时运行。多个任务靠行锁跳过彼此正在删除的行，不会重复删除或互相阻塞，但删除速率和连接数会随实例数放大；目前没有只允许一个实例清理的开关。直接使用存储库的宿主需自行调用 cleanup_expired_receipts；仅 connect/connect_existing 不会启动后台任务。服务启动后执行第一批：

- 按时间索引取最老的最多 500 条过期回执，使用行锁并跳过正在被其他事务锁定的行。
- 在同一条 SQL 中，按这些已锁定行的临时物理位置直接删除；行位置不持久化，也不跨语句复用。
- 满批后暂停 1 秒再执行下一批；不足一批、没有过期数据或失败时，暂停 60 秒。
- 清理事务的 SQL 超时为 2 秒，表锁等待上限 100 毫秒。失败回滚，并延后重试。停机信号可以打断空闲等待；执行中的批次先完成或超时，仍受服务已有停机宽限期控制。
- 500 是删除数量上限，不是索引访问次数的严格上限；大量被锁回执可能增加查找成本，因此同时设置数据库执行超时。

删除只是移除回执，空间由 PostgreSQL 自动清理机制回收用于复用，不保证数据库文件立即缩小。后台不运行 VACUUM FULL，不自动删除历史分区。

监控端点新增累计批次数 `dbproxy_receipt_cleanup_batches_total`、删除条数 `dbproxy_receipt_cleanup_deleted_total`、失败次数 `dbproxy_receipt_cleanup_failures_total`。成功删除记录条数和耗时日志，失败记录原因；不为监控周期性 COUNT 整张回执表。进程重启会重置这些进程内累计值。

### 并发重试

原来的“发现请求号冲突，再读取回执”之间存在清理竞争窗口。本轮修正为：读到回执后持有键共享锁到事务结束，防止清理删除；如果清理先删除了回执，则重新尝试声明请求号，按保留期之外的新请求处理。普通写入和回执仍在同一事务提交。

测试使用独立库中的语句触发器，精确暂停在冲突判断与读取之间，再运行清理并恢复重试，确认不会因回执消失报空行错误。测试触发器不进入生产迁移。

### 真实验证

使用已授权 Docker PostgreSQL 18.6-bookworm、Redis 8.8.1-trixie。新建隔离测试库，旧结构升级用测试库恢复到迁移 014 的表形状再运行正式迁移 015。

- 新增存储测试 6 项：旧回执宽限期、保留时间/行锁/超时恢复、十万条近期回执的索引与批次检查、8 个并发重试、精确暂停的清理竞争、恰好 168 小时及过期后的版本检查。
- 新增服务测试 1 项：后台按批清理 1,101 条过期回执，保留近期回执及单记录/多记录事务与 records，空闲时及时停止。
- 原有索引 3、存储 22、缓存修复并发 8、网络 2 项通过；本轮合计 **42 项真实依赖测试通过**。
- Rust 工作区 189 项、SDK 21 项、格式、Clippy、Actions 配置检查通过。协议格式没有变化，SDK 测试仍执行现有生成与构建流程。
- 未运行长期容量、完整故障矩阵、远程 CI。没有提交、推送或部署到业务环境。

### 捕获并修正的执行计划问题

初版用 request_id 连接候选表删除。即使候选 LIMIT 500，PG 仍可能选用连接计划扫描整个回执表；十万条近期数据回归因此失败。正式版本改为同一条语句内按已锁定行的位置删除，最终计划为保留期索引范围扫描加 Tid Scan，没有 Seq Scan。测试继续断言使用清理索引且没有全表扫描，没有靠禁用顺序扫描或删除断言绕过失败。

在 100,000 条近期、601 条过期样本中，正式方法三轮分别删除 500、101、0 条，近期回执全部保留。单次解释执行约 0.5 毫秒、共享页访问约 1,604 次；包含行锁和删除成本，共享访问不等于物理磁盘读取，也不是容量承诺。

证据保存在 `target/receipt-retention-validation/`：首次失败 `retention.log`，最终存储 `retention-final.log`，后台任务 `worker.log`，其余回归与代码检查各有日志。日常 CI 加入存储保留期测试，发布真实环境检查加入后台任务测试。

复测命令（独立空库、迁移授权标记、串行执行）：

```powershell
cargo test -p tiangz-dbproxy-storage --test receipt_retention --locked -- --ignored --nocapture --test-threads=1
cargo test -p tiangz-dbproxy-server --test receipt_cleanup_worker --locked -- --ignored --nocapture --test-threads=1
```

两套使用不同的 `DBPROXY_TEST_POSTGRES_URL`，并设置 `DBPROXY_TEST_ALLOW_SCHEMA_MIGRATION=1`；服务测试另需 `DBPROXY_REDIS_URL`。不要指向业务数据库：升级测试会暂时移除 015 的字段、索引和迁移登记，以验证旧库路径。

### 保留期如何选择（2026-09-23）

回执只服务一件事：调用方不确定上次是否写成功时，用同一请求号重发，DBProxy 凭回执回答“已写过”。保留期只需盖住调用方最晚可能重发的时刻，再加余量。

- TiangZ 主工程 `VersionedEntityRepository` 对存储暂不可用最多重试 3 次、退避上限 200 ms；SDK 在断线时自动重连重发一次，单次请求超时 5 秒。实际重发窗口是秒级到几十秒。
- 请求号带进程启动时间戳，进程重启后不会用旧请求号重发旧数据。
- 所有 Repository 保存都带期望版本号；回执删除后若仍有极迟的重发，会得到版本冲突，而不是重复写入。
- 关键经济操作走事务回执，不受本规则影响。

所以对现有调用方，几十分钟即足够正确性；默认取 24 小时是给其他 SDK 调用方、运维手工重跑和事后查询“这笔是否写成”留余量。业界例子：Stripe 幂等键至少保留 24 小时；AWS SQS FIFO 的去重窗口是 5 分钟。

**存储代价**：两小时实测（[acceptance-p08-2h-20260923.md](acceptance/acceptance-p08-2h-20260923.md)）每条普通回执约 1.5 KB（含一份完整写入内容和索引）。按每秒 100 次普通写估算：7 天约 90 GB，24 小时约 13 GB，1 小时约 0.5 GB。

**调整方法**：在配置 `storage` 段设置 `receiptRetentionHours`，重启生效；越界时启动前报错。多个实例连接同一租户库时应配置相同值，否则较短者决定实际删除时间。缩短保留期不会删除事务回执或业务数据，但会让“回执过期后同号重发按新请求处理”的窗口提前，调用方最晚重发时间必须短于配置值。

## 附录二：多记录事务回执退休（2026-10-14，分支 `feat/operation-receipt-retirement`）

### 为什么做

`dbproxy_multi_transactions` 和 `dbproxy_multi_transaction_records` 原本只增不减。按本地开发库实测，一个操作长期占约 2.5–3 KB（平均 2.7 条记录；payload 约 350 字节，只占三分之一）。日活 5 万、每人每天 200 次提交时，一年约 10 TB。只把 payload 换成摘要只能省约三分之一，所以改为真正删除，只留操作号标记。

### 规则

- 范围：只处理 `operation_kind='multi'` 且**没有提交效果**的操作，也就是 `ApplyMultiTransaction` 和 `appends`、`outboxEvents` 都为空的 `CommitRecords`。
  - 带效果的操作，其追加记录、效果和 Outbox 行引用事务头，而且是不可变的业务事实，所以永远保留。
  - 单记录事务 `dbproxy_transactions` 和交易表不在本次范围。
- 保留期：`storage.operationReceiptRetentionDays`，默认 30 天，取值 1–3650。按服务端认领时间 `dbproxy_operation_claims.claimed_at` 计算，从不使用客户端填的 `updated_at_unix_ms`。
- 退休：删除事务头，回执记录随外键级联删除；在 `dbproxy_operation_claims.retired_at` 写上退休时间。操作号这一行保留，是“这个号用过”的证据（约 175 字节/操作，含索引）。业务快照不受影响。
- 退休以后（标记还在时）：
  - `LoadMultiTransaction` 返回 `OPERATION_EXPIRED`，不返回“查无回执”；
  - 用这个操作号提交（原字节重提，或者内容不同），一律返回 `OPERATION_EXPIRED`，不会重新执行，也不会落到 CAS 冲突；
  - 从没用过的操作号，查询仍然返回“没有”。
- 后台任务：每个租户一个，和普通回执清理共用维护连接，互斥串行。
  - 每批最多 500 个操作，`FOR UPDATE SKIP LOCKED`，语句超时 5 秒、锁超时 100 ms；满批停 1 秒，否则停 60 秒。
  - 迁移 016 增加的部分索引 `dbproxy_operation_claims_multi_retention` 负责找到待退休的操作号；删除事务头和更新标记都按主键数组定位，避免整表哈希连接。
  - 实测：30 万个事务头、30 万个操作号时，一批 500 个约 15 ms，全部走索引。
- 指标：`dbproxy_operation_retirement_batches_total`、`_retired_total`、`_failures_total`。
- 标记删除（第二级保留期，0.7.6 起，见 [RELEASE-v0.7.6.md](releases/RELEASE-v0.7.6.md)）：退休满 `storage.retiredOperationRetentionDays`（默认 7 天，取值 1–3650）后删除操作号这一行。
  - 按服务端退休时间 `retired_at` 计算；同一个后台任务每轮先退休、再删标记，任一步满批停 1 秒，否则停 60 秒。每批最多 500，`FOR UPDATE SKIP LOCKED`，语句超时 5 秒、锁超时 100 ms。
  - 迁移 017 增加部分索引 `dbproxy_operation_claims_retired_purge(retired_at, operation_id) WHERE retired_at IS NOT NULL AND operation_kind = 'multi'`。
  - 标记删掉以后，这个操作号就和从没用过一样：`LoadMultiTransaction` 返回“没有回执”，用它提交按新操作处理。带期望版本号的提交（多记录事务都带）在记录已经变化后会得到版本冲突，不会重复写入；记录在这期间一直没变时，重提会再执行一次。所以第二级保留期必须长于调用方可能重发旧操作号的最长时间。
  - 指标：`dbproxy_operation_marker_purge_batches_total`、`_deleted_total`、`_failures_total`。

### 并发顺序

提交路径在认领操作号后，用 `FOR SHARE` 锁住这一行，再检查是否已退休；退休任务对同一行用 `FOR UPDATE SKIP LOCKED`。因此只有两种结果：

- 正在重提的操作号会被这一批跳过，下一批再退休；
- 或者退休先完成，重提看到已退休，返回 `OPERATION_EXPIRED`。

不会出现“事务头刚删、重提当成新操作执行”的情况。测试 `batches_are_bounded_and_skip_a_claim_held_by_a_replay` 覆盖了这一点。

删除标记也用 `FOR UPDATE SKIP LOCKED`：正被重提持有的标记这一批跳过，重提照样得到 `OPERATION_EXPIRED`。标记删掉之后才到的重提，按上面的规则当作新操作。测试 `retired_markers_are_deleted_after_their_retention` 覆盖了到期删除、未到期保留、持有时跳过，以及删除后查询为“没有”、原字节重提被版本冲突拒绝。

### 对调用方的要求

- 保留期必须长于调用方未决操作的最长存活时间。超过保留期还没处理完的操作，以后只能得到 `OPERATION_EXPIRED`，也就是结果未知。
- 回执保留期加标记保留期，必须长于调用方可能重发同一个操作号的最长时间；超过之后重发会被当作新操作（见上文“标记删除”）。
- 旧客户端（升级前的指纹）不认识 2007，会解成 `INTERNAL`。调用方如果把 `INTERNAL` 当结果未知，就是安全的：不会重复执行，但也得不到明确结论。新客户端可以单独识别这个码。

### 升级与回滚

- **所有连接同一数据库的 DBProxy 实例必须一起升级**：先停旧实例，再启动新实例。新实例一启动就会开始退休；旧实例不认识退休标记，查不到事务头时会回答“查无回执”，调用方可能把它当成没执行过。
- 退休一旦执行过，就**不能回滚**到旧版本，原因同上。回滚前必须确认没有任何已退休的操作号（`SELECT count(*) FROM dbproxy_operation_claims WHERE retired_at IS NOT NULL` 为 0）。
- 从旧版本升级时，已经超过 30 天的回执会在启动后分批退休。量大时会持续一段时间，每批之间停 1 秒。
- 升级到 0.7.6 时执行迁移 017（普通 `CREATE INDEX`，建索引期间阻塞对操作号表的写入；1000 万行约几十秒）。已经退休超过 7 天的标记会在启动后分批删除。删除标记后同样不能回滚到不认识它的旧版本：旧版本对没有标记的操作号同样回答“查无回执”，与新版本一致，但旧版本不会继续删除。

### 标记的上限

0.7.6 之前操作号标记随操作数线性增长、永不删除（每个操作约 175–310 字节，含索引与更新留下的旧行；苟道三国长稳 1000 个机器人约 3.3 GB/天）。第二级保留期之后，操作号表的稳态大小约为“每天操作数 × (回执保留天数 + 标记保留天数) × 每行大小”。

---

## 附录三：v0.8 迁移 018–020、租约与生产者回执清理及回退限制

`v0.8` 演进在迁移 `018`–`020` 中新增了生产者水位线回执、不可变事实归档索引与跨机器租约控制面，其清理规则与既有退休任务的隔离边界如下（完整升级、回退与运维手册见 [迁移 018–020 与回退限制](migrations-and-downgrade.md)）：

- **既有退休 SQL 的排除边界**：`operation_retirement.sql` 与 `operation_claim_purge.sql` 已排除保留前缀 `tz:ps:v1:%`（生产者流操作号）、仍存在于 `dbproxy_producer_results` 的操作号，以及被跨冷热永久索引 `dbproxy_fact_archive_index` 引用的操作号；上述两类操作号不参与按时间 TTL 的多记录事务退休。
- **生产者水位线回执与已封代次物理清理**：在同一维护连接（`receipt_cleanup`）与同一生产者清理周期内按顺序执行两步，均受 `storage.producerWatermarkPurgeEnabled`（默认 `true`）控制（关闭开关仅停止物理删除，绝不停止 `OPERATION_EXPIRED` 拒绝）：
  1. `producer_result_purge.sql` 分批清理（默认每批 500 行，`FOR UPDATE OF pr SKIP LOCKED`，语句超时 5 秒、锁超时 100 ms），只删除 `epoch <= sealed_max_epoch` 或 `epoch = active_epoch AND seq <= retired_through` 的合格回执；
  2. `producer_sealed_epoch_purge.sql` 按 `dbproxy_producer_sealed_epochs_purge_scan (sealed_at, tenant_id, producer_id, epoch)` 索引清理严格早于保留截止点（`sealed_at < cutoff`）且 `dbproxy_producer_results` 中该 `(tenant_id, producer_id, epoch)` 已无残留结果行的历史封口记录（`FOR UPDATE SKIP LOCKED LIMIT $2`，语句超时 5 秒、锁超时 100 ms）。保留时长由 `storage.producerSealedEpochRetentionSecs` 配置（默认 `604800` 秒 / 7 天，范围 `3600..=315360000`）。`dbproxy_producer_streams.(sealed_max_epoch, sealed_last_seq)` 快路径不受影响；被清理的更早历史代次（`epoch < sealed_max_epoch`）再次调用 `SealProducerEpoch` 时返回 `OPERATION_EXPIRED`。指标为 `dbproxy_producer_sealed_epoch_purge_{batches,deleted,failures}_total`。
- **`dbproxy_lease_requests` 租约回执有界保留清理**：`lease_request_purge.sql` 在独立维护连接上按 `dbproxy_lease_requests_created_at` 索引删除严格早于保留截止点（`created_at < cutoff`）的记录（`FOR UPDATE SKIP LOCKED LIMIT $2`，语句超时 5 秒、锁超时 100 ms）。`dbproxy-server` 配置项为 `storage.leaseRequestPurgeEnabled`（默认 `true`）、`storage.leaseRequestRetentionSecs`（默认 `86400`，范围 `1..=315360000`）、`storage.leaseRequestPurgeBatchSize`（默认 `500`，范围 `1..=10000`）、`storage.leaseRequestPurgeIntervalSecs`（默认 `30`，范围 `1..=86400`）；独立 `tiangz-lease-authority` 二进制使用对应 CLI 参数并共享同一清理任务与 Prometheus 指标（`dbproxy_lease_request_purge_*`）。
- **清理截止点时钟来源**：`dbproxy_lease_requests` 与 `dbproxy_producer_sealed_epochs` 两类按时间窗口清理任务的截止点 `cutoff_ms` 由 DBProxy / LeaseAuthority 进程墙钟（`SystemTime::now()`）减去配置的保留时长计算，而表内 `created_at` / `sealed_at` 写入时由 PostgreSQL 服务器 `clock_timestamp()` 生成（始终不使用客户端业务时间戳）。进程与数据库主机之间的时钟偏差仅平移有效保留期边界，部署时应保持 NTP 同步并留出充足保留余量（详见 [迁移 018–020 与回退限制](migrations-and-downgrade.md#5-遗留与后续v08-复评登记不阻断合入)）。
- **禁止直接回退回 `0.7.x`**：迁移 `018`–`020` 无 DOWN 迁移；① 迁移 `019` 的 `dbproxy_fact_archive_index.operation_id` 与 `dbproxy_append_fact_hot_entries.operation_id` 引用 `dbproxy_operation_claims(operation_id)` 且未带 `ON DELETE`，回退到 `0.7.x` 后旧退休 SQL 未排除归档索引会导致整批 `DELETE` 外键失败并持续报错；② 旧 `0.7.x` 退休 SQL 未排除 `tz:ps:v1:%`，回退后会按 TTL 退休生产者 claim，破坏 `claim_operation` 的同 ID 跨种类冲突保护。
- **事实归档切换与入口状态**：`dbproxy_fact_archive_index` 不检查旧表 `dbproxy_append_records` 同键，切换流量前须先通过 `backfill_legacy_append_records` 完成存量回填与增量追平（`CommitRecords` 接入归档表与归档服务端 RPC / CLI 归入后续里程碑）。
