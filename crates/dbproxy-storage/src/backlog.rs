//! Redis-backed durable backlog for ordinary snapshots.
//! Redis 持久普通快照积压队列。
//!
//! 该模块与 RedisSnapshotCache 分离：缓存丢失只会降低读取性能，backlog 丢失则代表
//! 尚未落 PostgreSQL 的普通快照无法恢复。因此本地和生产 Redis 都必须启用持久化，
//! 并由部署层监控 AOF/RDB 状态。
//! This module is intentionally separate from RedisSnapshotCache. Losing a cache only
//! reduces read performance; losing a backlog can lose a snapshot that has not reached
//! PostgreSQL yet. Deployments must enable Redis persistence and monitor its durability.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use redis::Script;
use redis::aio::ConnectionManager;
use tiangz_dbproxy_core::{RecordKey, SnapshotWrite, StoreError};
use tokio::sync::Mutex;

use crate::{
    CommittedIdempotencyRecord, PostgresSnapshotStore, StorageError, StorageMetrics,
    open_redis_connection_manager,
};

#[path = "backlog_enqueue.rs"]
mod enqueue;
pub use enqueue::{
    DEFAULT_BACKLOG_REQUEST_RETENTION_MS, EnqueueAck, EnqueueBatchConfig,
    MAX_BACKLOG_REQUEST_RETENTION_MS,
};
use enqueue::{EnqueueBatcher, EnqueueEntry, RedisEnqueueSink};

const PENDING_KEY: &str = "dbproxy:snapshot-backlog:pending";
const PROCESSING_KEY: &str = "dbproxy:snapshot-backlog:processing";
const LEASES_KEY: &str = "dbproxy:snapshot-backlog:leases";
const LEASE_SEQUENCE_KEY: &str = "dbproxy:snapshot-backlog:lease-sequence";
const ENTRY_PREFIX: &str = "dbproxy:snapshot-backlog:entry:";
pub(crate) const REQUEST_PREFIX: &str = "dbproxy:snapshot-backlog:request:";
const FENCE_SEQUENCE_KEY: &str = "dbproxy:snapshot-backlog:fence-sequence";
const QUARANTINE_PAYLOADS_KEY: &str = "dbproxy:snapshot-backlog:quarantine:payloads";
const QUARANTINE_META_KEY: &str = "dbproxy:snapshot-backlog:quarantine:meta";
const QUARANTINE_SEQUENCE_KEY: &str = "dbproxy:snapshot-backlog:quarantine-sequence";
const QUARANTINE_ORDER_KEY: &str = "dbproxy:snapshot-backlog:quarantine:order";
/// Redis 积压隔离区最大保留条数，超出时按 FIFO 淘汰最旧坏条目，防止内存无限增长。
/// Maximum quarantined entries kept in Redis before FIFO eviction bounds hash memory.
pub const MAX_BACKLOG_QUARANTINE_ENTRIES: usize = 256;
/// 带防护序号的条目格式："\0Q1:<序号>:<bincode快照>"。旧格式直接是bincode，首字节是非空request_id的长度，不会是0。
/// Sequenced entry format "\0Q1:<sequence>:<bincode snapshot>". Legacy entries are plain bincode whose first byte is
/// the length of a non-empty request_id, so it is never 0.
const SEQUENCED_ENTRY_TAG: &[u8] = b"\0Q1:";
const RECLAIM_LIMIT: i64 = 128;

macro_rules! parse_entry_lua {
    () => {
        r#"
local function parse_entry(raw)
    if not raw then
        return nil
    end
    local seq_text = '0'
    local body = raw
    if string.sub(raw, 1, 4) == '\0Q1:' then
        local sep = string.find(raw, ':', 5, true)
        if not sep or sep == 5 then
            return nil
        end
        seq_text = string.sub(raw, 5, sep - 1)
        if not string.match(seq_text, '^%d+$') then
            return nil
        end
        body = string.sub(raw, sep + 1)
    end
    local n = #body
    if n < 2 then
        return nil
    end
    local b1 = string.byte(body, 1)
    local id_len, id_pos
    if b1 == 0 then
        return nil
    elseif b1 <= 250 then
        id_len = b1
        id_pos = 2
    elseif b1 == 251 then
        if n < 4 then
            return nil
        end
        id_len = string.byte(body, 2) + string.byte(body, 3) * 256
        id_pos = 4
    elseif b1 == 252 then
        if n < 6 then
            return nil
        end
        id_len = string.byte(body, 2)
            + string.byte(body, 3) * 256
            + string.byte(body, 4) * 65536
            + string.byte(body, 5) * 16777216
        id_pos = 6
    else
        return nil
    end
    if id_len == 0 or (id_pos + id_len - 1) > n then
        return nil
    end
    local req_id = string.sub(body, id_pos, id_pos + id_len - 1)
    local rest = string.sub(body, id_pos + id_len)
    return req_id, redis.sha1hex(rest), seq_text
end

local function parse_marker(val)
    if not val or #val < 44 then
        return nil
    end
    local prefix = string.sub(val, 1, 2)
    if (prefix ~= 'C:' and prefix ~= 'P:') or string.byte(val, 43) ~= 58 then
        return nil
    end
    local seq_text = string.sub(val, 44)
    if not string.match(seq_text, '^%d+$') then
        return nil
    end
    return string.sub(prefix, 1, 1), string.sub(val, 3, 42), seq_text
end

local function backfill_request_marker(raw, request_prefix, retention_ms)
    local req_id, fp, seq_text = parse_entry(raw)
    if not req_id then
        return
    end
    local req_key = request_prefix .. tostring(#req_id) .. ':' .. req_id
    if redis.call('EXISTS', req_key) == 0 then
        redis.call('SET', req_key, 'C:' .. fp .. ':' .. seq_text, 'PX', retention_ms)
    end
end
"#
    };
}

// 批内顺序写入，按 request_id 维护两阶段（P: 预留序号 -> 写入槽位与有序集 -> C: 提交）幂等标记，并兼容 v0.7.6 旧条目回填：
// 1. 若脚本在写入 entry/pending 时因 -OOM 中断，request_key 停留在 P: 状态，重试会按原序号补齐写入而不跳过落盘；
// 2. 覆盖或领取缺少 request_key 的 v0.7.6 旧条目时自动回填 C: 标记，防止滚动升级期间跨版本重试覆盖较新快照；
// 3. 原子子批（enqueue_multi）先做整批冲突预检，任一冲突则整组不写（返回 0/-1），非原子子批按单条返回 0/1。
const ENQUEUE_BATCH_SCRIPT: &str = concat!(
    parse_entry_lua!(),
    r#"
local score = ARGV[1]
local retention_ms = tonumber(ARGV[2])
local request_prefix = ARGV[3]
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000000 + tonumber(clock[2])
local sequence = tonumber(redis.call('GET', KEYS[2]) or '0')
local outcomes = {}

local function check_conflict(entry_key, fp, request_key, displaced_fp)
    local existing = redis.call('GET', request_key)
    local state, saved_fp = parse_marker(existing)
    if state then
        return saved_fp ~= fp
    end
    if displaced_fp and displaced_fp[request_key] then
        return displaced_fp[request_key] ~= fp
    end
    local prev = redis.call('GET', entry_key)
    if prev then
        local prev_id, prev_fp = parse_entry(prev)
        if prev_id and (request_prefix .. tostring(#prev_id) .. ':' .. prev_id) == request_key then
            return prev_fp ~= fp
        end
    end
    return false
end

local arg_idx = 4
while arg_idx <= #ARGV do
    local atomic = (ARGV[arg_idx] == '1')
    local chunk_len = tonumber(ARGV[arg_idx + 1])
    local chunk_base = arg_idx + 2
    arg_idx = chunk_base + chunk_len * 4

    local chunk_aborted = false
    local item_conflicts = {}
    if atomic and chunk_len > 1 then
        local displaced_fp = {}
        for i = 0, chunk_len - 1 do
            local base = chunk_base + i * 4
            local entry_key = ARGV[base]
            local prev = redis.call('GET', entry_key)
            if prev then
                local prev_id, prev_fp = parse_entry(prev)
                if prev_id then
                    local prev_rk = request_prefix .. tostring(#prev_id) .. ':' .. prev_id
                    if not displaced_fp[prev_rk] then
                        displaced_fp[prev_rk] = prev_fp
                    end
                end
            end
        end
        local seen_fp = {}
        for i = 0, chunk_len - 1 do
            local base = chunk_base + i * 4
            local entry_key = ARGV[base]
            local encoded = ARGV[base + 1]
            local request_key = ARGV[base + 3]
            local _, fp = parse_entry(encoded)
            local conflict = false
            if seen_fp[request_key] and seen_fp[request_key] ~= fp then
                conflict = true
            elseif check_conflict(entry_key, fp, request_key, displaced_fp) then
                conflict = true
            else
                seen_fp[request_key] = fp
            end
            item_conflicts[i + 1] = conflict
            if conflict then
                chunk_aborted = true
            end
        end
    end

    if chunk_aborted then
        for i = 1, chunk_len do
            if item_conflicts[i] then
                table.insert(outcomes, 0)
            else
                table.insert(outcomes, -1)
            end
        end
    else
        for i = 0, chunk_len - 1 do
            local base = chunk_base + i * 4
            local entry_key = ARGV[base]
            local encoded = ARGV[base + 1]
            local member = ARGV[base + 2]
            local request_key = ARGV[base + 3]
            local _, fp = parse_entry(encoded)
            local existing = redis.call('GET', request_key)
            local state, saved_fp, orig_seq_text = parse_marker(existing)
            if state then
                if saved_fp ~= fp then
                    table.insert(outcomes, 0)
                elseif state == 'C' then
                    redis.call('SET', request_key, existing, 'PX', retention_ms)
                    table.insert(outcomes, 1)
                else
                    local orig_seq = tonumber(orig_seq_text)
                    if orig_seq > sequence then
                        sequence = orig_seq
                        redis.call('SET', KEYS[2], orig_seq_text)
                    end
                    local prev = redis.call('GET', entry_key)
                    local superseded = false
                    if prev then
                        local prev_id, prev_fp, prev_seq_text = parse_entry(prev)
                        local prev_seq = tonumber(prev_seq_text or '0') or 0
                        if prev_seq > orig_seq then
                            superseded = true
                        elseif prev_id then
                            local prev_rk = request_prefix .. tostring(#prev_id) .. ':' .. prev_id
                            if prev_rk ~= request_key and redis.call('EXISTS', prev_rk) == 0 then
                                redis.call('ZADD', KEYS[1], 'NX', score, member)
                                redis.call('SET', prev_rk, 'C:' .. prev_fp .. ':' .. prev_seq_text, 'PX', retention_ms)
                            end
                        end
                    end
                    if not superseded then
                        redis.call('SET', entry_key, '\0Q1:' .. orig_seq_text .. ':' .. encoded)
                        redis.call('ZADD', KEYS[1], 'NX', score, member)
                    end
                    redis.call('SET', request_key, 'C:' .. fp .. ':' .. orig_seq_text, 'PX', retention_ms)
                    table.insert(outcomes, 1)
                end
            else
                local prev = redis.call('GET', entry_key)
                local prev_id, prev_fp, prev_seq_text
                if prev then
                    prev_id, prev_fp, prev_seq_text = parse_entry(prev)
                end
                local prev_rk = prev_id and (request_prefix .. tostring(#prev_id) .. ':' .. prev_id) or nil
                if prev_rk == request_key then
                    if prev_fp ~= fp then
                        table.insert(outcomes, 0)
                    else
                        redis.call('ZADD', KEYS[1], 'NX', score, member)
                        redis.call('SET', request_key, 'C:' .. prev_fp .. ':' .. prev_seq_text, 'PX', retention_ms)
                        table.insert(outcomes, 1)
                    end
                else
                    if prev_rk and redis.call('EXISTS', prev_rk) == 0 then
                        redis.call('ZADD', KEYS[1], 'NX', score, member)
                        redis.call('SET', prev_rk, 'C:' .. prev_fp .. ':' .. prev_seq_text, 'PX', retention_ms)
                    end
                    if now > sequence then sequence = now else sequence = sequence + 1 end
                    local seq_text = string.format('%.0f', sequence)
                    redis.call('SET', KEYS[2], seq_text)
                    redis.call('SET', request_key, 'P:' .. fp .. ':' .. seq_text, 'PX', retention_ms)
                    redis.call('SET', entry_key, '\0Q1:' .. seq_text .. ':' .. encoded)
                    redis.call('ZADD', KEYS[1], 'NX', score, member)
                    redis.call('SET', request_key, 'C:' .. fp .. ':' .. seq_text, 'PX', retention_ms)
                    table.insert(outcomes, 1)
                end
            end
        end
    end
end
return outcomes
"#
);

const SEED_IDEMPOTENCY_SCRIPT: &str = r#"
local seeded = 0
for i = 1, #ARGV, 3 do
    local request_key = ARGV[i]
    local fp = ARGV[i + 1]
    local ttl_ms = tonumber(ARGV[i + 2])
    if ttl_ms and ttl_ms > 0 and fp and #fp == 40 then
        local ok = redis.call('SET', request_key, 'C:' .. fp .. ':0', 'NX', 'PX', ttl_ms)
        if ok then
            seeded = seeded + 1
        end
    end
end
return seeded
"#;

const CLAIM_SCRIPT: &str = concat!(
    parse_entry_lua!(),
    r#"
-- 租约时间统一用Redis时钟，不受各DBProxy节点时钟偏差影响。 / Leases use the Redis clock, immune to DBProxy clock skew.
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local deadline = now + tonumber(ARGV[1])
local request_prefix = ARGV[4]
local retention_ms = tonumber(ARGV[5])
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now, 'LIMIT', 0, ARGV[3])
for _, member in ipairs(expired) do
    if redis.call('EXISTS', ARGV[2] .. member) == 1 then
        redis.call('ZADD', KEYS[1], 'NX', now, member)
    end
    redis.call('ZREM', KEYS[2], member)
    redis.call('HDEL', KEYS[3], member)
end

local scan_limit = tonumber(ARGV[3])
local candidates = redis.call('ZRANGE', KEYS[1], 0, scan_limit - 1, 'WITHSCORES')
for i = 1, #candidates, 2 do
    local member = candidates[i]
    local payload = redis.call('GET', ARGV[2] .. member)
    -- 仍有有效租约的记录不重复领取：其ACK会把更新的载荷重新排队，避免两个worker并发落库、旧值后到覆盖新值。
    -- Skip records still under a live lease: its ACK re-queues the newer payload, so two workers never flush
    -- one record concurrently and let an older value land last.
    if not payload or redis.call('ZSCORE', KEYS[2], member) then
        redis.call('ZREM', KEYS[1], member)
    else
        backfill_request_marker(payload, request_prefix, retention_ms)
        local lease = tostring(redis.call('INCR', KEYS[4]))
        redis.call('ZADD', KEYS[2], deadline, member)
        redis.call('HSET', KEYS[3], member, lease)
        redis.call('ZREM', KEYS[1], member)
        return { member, lease, payload }
    end
end
return {}
"#
);

const CLAIM_MULTI_SCRIPT: &str = concat!(
    parse_entry_lua!(),
    r#"
-- 租约时间统一用Redis时钟，不受各DBProxy节点时钟偏差影响。 / Leases use the Redis clock, immune to DBProxy clock skew.
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local deadline = now + tonumber(ARGV[1])
local request_prefix = ARGV[5]
local retention_ms = tonumber(ARGV[6])
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now, 'LIMIT', 0, ARGV[3])
for _, member in ipairs(expired) do
    if redis.call('EXISTS', ARGV[2] .. member) == 1 then
        redis.call('ZADD', KEYS[1], 'NX', now, member)
    end
    redis.call('ZREM', KEYS[2], member)
    redis.call('HDEL', KEYS[3], member)
end

local claimed = {}
local claim_limit = tonumber(ARGV[4])
local scan_limit = tonumber(ARGV[3]) + claim_limit
local candidates = redis.call('ZRANGE', KEYS[1], 0, scan_limit - 1, 'WITHSCORES')
for i = 1, #candidates, 2 do
    if (#claimed / 3) >= claim_limit then
        break
    end
    local member = candidates[i]
    local payload = redis.call('GET', ARGV[2] .. member)
    -- 仍有有效租约的记录不重复领取：其ACK会把更新的载荷重新排队，避免两个worker并发落库、旧值后到覆盖新值。
    -- Skip records still under a live lease: its ACK re-queues the newer payload, so two workers never flush
    -- one record concurrently and let an older value land last.
    if not payload or redis.call('ZSCORE', KEYS[2], member) then
        redis.call('ZREM', KEYS[1], member)
    else
        backfill_request_marker(payload, request_prefix, retention_ms)
        local lease = tostring(redis.call('INCR', KEYS[4]))
        redis.call('ZADD', KEYS[2], deadline, member)
        redis.call('HSET', KEYS[3], member, lease)
        redis.call('ZREM', KEYS[1], member)
        table.insert(claimed, member)
        table.insert(claimed, lease)
        table.insert(claimed, payload)
    end
end
return claimed
"#
);

const ACK_SCRIPT: &str = r#"
if redis.call('HGET', KEYS[2], ARGV[2]) ~= ARGV[1] then
    return 0
end

local current = redis.call('GET', ARGV[4] .. ARGV[2])
if not current then
    redis.call('HDEL', KEYS[2], ARGV[2])
    redis.call('ZREM', KEYS[1], ARGV[2])
    redis.call('ZREM', KEYS[3], ARGV[2])
    return 1
end
if current == ARGV[3] then
    redis.call('DEL', ARGV[4] .. ARGV[2])
    redis.call('HDEL', KEYS[2], ARGV[2])
    redis.call('ZREM', KEYS[1], ARGV[2])
    redis.call('ZREM', KEYS[3], ARGV[2])
    return 1
end

redis.call('ZADD', KEYS[3], 'NX', ARGV[5], ARGV[2])
redis.call('HDEL', KEYS[2], ARGV[2])
redis.call('ZREM', KEYS[1], ARGV[2])
return 2
"#;

const ACK_MULTI_SCRIPT: &str = r#"
local results = {}
local entry_prefix = ARGV[1]
local now = ARGV[2]
for index = 3, #ARGV, 3 do
    local lease = ARGV[index]
    local member = ARGV[index + 1]
    local encoded = ARGV[index + 2]
    if redis.call('HGET', KEYS[2], member) ~= lease then
        table.insert(results, 0)
    else
        local current = redis.call('GET', entry_prefix .. member)
        if not current then
            redis.call('HDEL', KEYS[2], member)
            redis.call('ZREM', KEYS[1], member)
            redis.call('ZREM', KEYS[3], member)
            table.insert(results, 1)
        elseif current == encoded then
            redis.call('DEL', entry_prefix .. member)
            redis.call('HDEL', KEYS[2], member)
            redis.call('ZREM', KEYS[1], member)
            redis.call('ZREM', KEYS[3], member)
            table.insert(results, 1)
        else
            redis.call('ZADD', KEYS[3], 'NX', now, member)
            redis.call('HDEL', KEYS[2], member)
            redis.call('ZREM', KEYS[1], member)
            table.insert(results, 2)
        end
    end
end
return results
"#;

const QUARANTINE_MULTI_SCRIPT: &str = r#"
local results = {}
local evicted_count = 0
local entry_prefix = ARGV[1]
local now = ARGV[2]
local max_entries = tonumber(ARGV[3])
for index = 4, #ARGV, 4 do
    local lease = ARGV[index]
    local member = ARGV[index + 1]
    local encoded = ARGV[index + 2]
    local meta = ARGV[index + 3]
    if redis.call('HGET', KEYS[2], member) ~= lease then
        table.insert(results, 0)
    else
        if max_entries > 0 then
            -- Deterministic qid tied to (member, lease) + tracking in KEYS[7] before HSET prevents
            -- repeated retries after partial OOM from leaking untracked orphan payloads.
            local qid = member .. ':' .. lease
            redis.call('LREM', KEYS[7], 0, qid)
            while redis.call('LLEN', KEYS[7]) >= max_entries do
                local evicted = redis.call('LPOP', KEYS[7])
                if not evicted then
                    break
                end
                redis.call('HDEL', KEYS[4], evicted)
                redis.call('HDEL', KEYS[5], evicted)
                evicted_count = evicted_count + 1
            end
            redis.call('RPUSH', KEYS[7], qid)
            redis.call('HSET', KEYS[4], qid, encoded)
            redis.call('HSET', KEYS[5], qid, meta)
        end
        local current = redis.call('GET', entry_prefix .. member)
        if not current then
            redis.call('HDEL', KEYS[2], member)
            redis.call('ZREM', KEYS[1], member)
            redis.call('ZREM', KEYS[3], member)
            table.insert(results, 1)
        elseif current == encoded then
            redis.call('DEL', entry_prefix .. member)
            redis.call('HDEL', KEYS[2], member)
            redis.call('ZREM', KEYS[1], member)
            redis.call('ZREM', KEYS[3], member)
            table.insert(results, 1)
        else
            redis.call('ZADD', KEYS[3], 'NX', now, member)
            redis.call('HDEL', KEYS[2], member)
            redis.call('ZREM', KEYS[1], member)
            table.insert(results, 2)
        end
    end
end
table.insert(results, evicted_count)
return results
"#;

const RELEASE_SCRIPT: &str = r#"
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then
    return 0
end
if redis.call('EXISTS', ARGV[4] .. ARGV[1]) == 1 then
    redis.call('ZADD', KEYS[3], 'NX', ARGV[3], ARGV[1])
end
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[1], ARGV[1])
return 1
"#;

const RELEASE_MULTI_SCRIPT: &str = r#"
local results = {}
local entry_prefix = ARGV[1]
local now = ARGV[2]
for index = 3, #ARGV, 2 do
    local member = ARGV[index]
    local lease = ARGV[index + 1]
    if redis.call('HGET', KEYS[2], member) ~= lease then
        table.insert(results, 0)
    else
        if redis.call('EXISTS', entry_prefix .. member) == 1 then
            redis.call('ZADD', KEYS[3], 'NX', now, member)
        end
        redis.call('HDEL', KEYS[2], member)
        redis.call('ZREM', KEYS[1], member)
        table.insert(results, 1)
    end
end
return results
"#;

const RENEW_SCRIPT: &str = r#"
local clock = redis.call('TIME')
local deadline = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000) + tonumber(ARGV[3])
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then
    return 0
end
if redis.call('EXISTS', ARGV[4] .. ARGV[1]) == 0 then
    return 0
end
redis.call('ZADD', KEYS[1], deadline, ARGV[1])
return 1
"#;

/// Redis 中一次被领取的普通快照；只有持有有效 lease 的消费者才能确认或释放。
/// One claimed ordinary snapshot; only the valid lease holder may acknowledge or release it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotBacklogLease {
    pub request: SnapshotWrite,
    /// 入队时分配的防护序号；升级前入队的旧条目为 None，落库时按 0 处理。
    /// Fence sequence assigned at enqueue; legacy entries enqueued before the upgrade have None and flush as 0.
    pub fence_sequence: Option<u64>,
    member: String,
    lease_id: String,
    encoded: Vec<u8>,
}

/// ACK 的结果，用于区分正常删除、被更新快照替代和 lease 已失效。
/// ACK outcome distinguishing removal, supersession by a newer snapshot, and lease loss.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotBacklogAck {
    Removed,
    Superseded,
    LeaseLost,
}

/// Point-in-time depth information for the durable Redis snapshot backlog.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RedisSnapshotBacklogStats {
    pub pending: u64,
    pub processing: u64,
    pub quarantined: u64,
    pub oldest_pending_age_ms: Option<u64>,
}

/// Redis AOF-backed ordinary snapshot backlog.
/// 基于 Redis AOF 的普通快照持久积压队列。
#[derive(Clone)]
pub struct RedisSnapshotBacklog {
    enqueue: EnqueueBatcher,
    worker_connection: Arc<Mutex<ConnectionManager>>,
    stats_connection: Arc<Mutex<ConnectionManager>>,
    request_retention_ms: i64,
    max_quarantine_entries: usize,
}

struct QuarantineTarget<'a> {
    lease_id: &'a str,
    member: &'a str,
    encoded: &'a [u8],
    request_id: Option<&'a str>,
    fence_sequence: Option<u64>,
    reason: &'a str,
}

struct CorruptClaimedEntry {
    member: String,
    lease_id: String,
    encoded: Vec<u8>,
    request_id: Option<String>,
    fence_sequence: Option<u64>,
    error: StorageError,
}

impl RedisSnapshotBacklog {
    /// 连接 Redis；不会自动改变 Redis 的持久化配置。
    /// Connect to Redis; persistence configuration remains a deployment responsibility.
    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        Self::connect_with_config(url, EnqueueBatchConfig::default()).await
    }

    /// 使用指定组提交参数连接。 / Connect with explicit group-commit limits.
    pub async fn connect_with_config(
        url: &str,
        config: EnqueueBatchConfig,
    ) -> Result<Self, StorageError> {
        Self::connect_with_metrics(url, config, Arc::new(StorageMetrics::default())).await
    }

    pub async fn connect_with_metrics(
        url: &str,
        config: EnqueueBatchConfig,
        metrics: Arc<StorageMetrics>,
    ) -> Result<Self, StorageError> {
        config.validate()?;
        let request_retention_ms =
            i64::try_from(config.request_retention.as_millis()).map_err(|_| {
                StorageError::InvalidRedisDurabilityBudget(
                    "enqueue request retention exceeds i64 milliseconds",
                )
            })?;
        // Keep AOF acknowledgement, lease processing, and observability independent. A slow
        // WAITAOF or a reconnect in one role must not hold up either of the other two roles.
        let (sink, worker_connection, stats_connection) = tokio::try_join!(
            RedisEnqueueSink::connect(url, config, metrics.clone()),
            open_redis_connection_manager(url),
            open_redis_connection_manager(url),
        )?;
        Ok(Self {
            enqueue: EnqueueBatcher::spawn_with_metrics(sink, config, metrics),
            worker_connection: Arc::new(Mutex::new(worker_connection)),
            stats_connection: Arc::new(Mutex::new(stats_connection)),
            request_retention_ms,
            max_quarantine_entries: MAX_BACKLOG_QUARANTINE_ENTRIES,
        })
    }

    /// Configured per-request-ID deduplication retention window.
    pub fn request_retention(&self) -> Duration {
        Duration::from_millis(self.request_retention_ms.max(0) as u64)
    }

    /// Seed Redis `req:<request_id>` markers with `C:<fp>:0` via `SET ... NX PX <remaining_ttl_ms>`.
    /// Used on startup after an upgrade from v0.7.6 so late retries of already-ACKed requests return
    /// idempotent success without overwriting newer accepted writes in Redis. Sends only compact 40-char
    /// SHA-1 fingerprints to Redis (never full snapshot payloads).
    pub async fn seed_committed_idempotency_requests(
        &self,
        records: &[CommittedIdempotencyRecord],
    ) -> Result<usize, StorageError> {
        const CHUNK_SIZE: usize = 256;
        if records.is_empty() {
            return Ok(0);
        }
        let max_ttl_ms = self.request_retention_ms.max(1) as u64;
        let script = Script::new(SEED_IDEMPOTENCY_SCRIPT);
        let mut connection = self.worker_connection.lock().await;
        let mut seeded = 0usize;
        for chunk in records.chunks(CHUNK_SIZE) {
            let mut invocation = script.prepare_invoke();
            let mut count = 0usize;
            for item in chunk {
                if item.remaining_ttl_ms == 0 {
                    continue;
                }
                if item.fingerprint.len() != 40
                    || !item
                        .fingerprint
                        .bytes()
                        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
                {
                    return Err(StorageError::BacklogProtocol(
                        "committed idempotency fingerprint must be 40 lowercase hex chars"
                            .to_string(),
                    ));
                }
                let ttl_ms = item.remaining_ttl_ms.min(max_ttl_ms) as i64;
                invocation
                    .arg(Self::request_key(&item.request_id))
                    .arg(&item.fingerprint)
                    .arg(ttl_ms);
                count += 1;
            }
            if count == 0 {
                continue;
            }
            let added: i64 = invocation.invoke_async(&mut *connection).await?;
            seeded += usize::try_from(added).unwrap_or(0);
        }
        Ok(seeded)
    }

    /// Startup idempotency backfill: paginate completely through the `request_retention` window
    /// of committed unconditional `dbproxy_idempotency` rows in byte-budgeted pages (constant O(page)
    /// memory, no silent row truncation) and seed `C:<fp>:0` markers into Redis using `SET ... NX PX`.
    pub async fn backfill_committed_idempotency_from_postgres(
        &self,
        postgres: &PostgresSnapshotStore,
    ) -> Result<usize, StorageError> {
        let retention = self.request_retention();
        self.backfill_committed_idempotency_with(|cursor, limit| async move {
            postgres
                .load_recent_queued_idempotency_page(retention, cursor.as_ref(), limit)
                .await
        })
        .await
    }

    pub(crate) async fn backfill_committed_idempotency_with<F, Fut>(
        &self,
        mut fetch_page: F,
    ) -> Result<usize, StorageError>
    where
        F: FnMut(Option<(SystemTime, String)>, i64) -> Fut,
        Fut: std::future::Future<Output = Result<crate::CommittedIdempotencyPage, StorageError>>,
    {
        const PAGE_SIZE: i64 = 256;
        let mut cursor: Option<(SystemTime, String)> = None;
        let mut pages = 0usize;
        let mut scanned_rows = 0usize;
        let mut total_seeded = 0usize;
        loop {
            let page = fetch_page(cursor, PAGE_SIZE).await?;
            if page.scanned_rows == 0 {
                break;
            }
            pages += 1;
            scanned_rows += page.scanned_rows;
            total_seeded += self
                .seed_committed_idempotency_requests(&page.records)
                .await?;
            cursor = page.next_cursor;
            if !page.has_more || cursor.is_none() {
                break;
            }
        }
        tracing::info!(
            pages,
            scanned_rows,
            seeded_requests = total_seeded,
            retention_ms = self.request_retention_ms,
            "completed startup idempotency backfill"
        );
        Ok(total_seeded)
    }

    #[cfg(test)]
    pub(crate) fn with_max_quarantine_entries(mut self, max_entries: usize) -> Self {
        self.max_quarantine_entries = max_entries;
        self
    }

    /// 返回稳定的记录成员名；长度前缀避免业务键包含冒号时发生碰撞。
    /// Build a stable record member; length prefixes avoid collisions when keys contain colons.
    pub fn member(record: &RecordKey) -> String {
        format!(
            "{}:{}:{}:{}",
            record.namespace.len(),
            record.namespace,
            record.key.len(),
            record.key
        )
    }

    fn entry_key(member: &str) -> String {
        format!("{ENTRY_PREFIX}{member}")
    }

    pub(crate) fn request_key(request_id: &str) -> String {
        format!("{REQUEST_PREFIX}{}:{}", request_id.len(), request_id)
    }

    fn now_unix_ms() -> Result<i64, StorageError> {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| StorageError::BacklogClock(error.to_string()))?
            .as_millis();
        i64::try_from(millis).map_err(|_| StorageError::BacklogTimestampTooLarge)
    }

    /// 租约长度交给Redis脚本按Redis时钟计算到期时间。 / The Redis script computes the deadline on the Redis clock.
    fn lease_length(lease_ms: u64) -> Result<i64, StorageError> {
        i64::try_from(lease_ms).map_err(|_| StorageError::BacklogLeaseTooLarge { lease_ms })
    }

    /// 解析积压条目：新格式带防护序号，旧格式（升级前入队）没有。
    /// Parse a backlog entry: the sequenced format carries a fence sequence, legacy entries do not.
    fn decode_entry(bytes: &[u8]) -> Result<(Option<u64>, SnapshotWrite), StorageError> {
        let Some(rest) = bytes.strip_prefix(SEQUENCED_ENTRY_TAG) else {
            return Ok((None, Self::decode(bytes)?));
        };
        let separator = rest.iter().position(|byte| *byte == b':').ok_or_else(|| {
            StorageError::BacklogProtocol("sequenced entry has no separator".to_string())
        })?;
        let sequence = std::str::from_utf8(&rest[..separator])
            .ok()
            .and_then(|text| text.parse::<u64>().ok())
            .filter(|sequence| i64::try_from(*sequence).is_ok())
            .ok_or_else(|| {
                StorageError::BacklogProtocol("sequenced entry has an invalid sequence".to_string())
            })?;
        Ok((Some(sequence), Self::decode(&rest[separator + 1..])?))
    }

    fn encode(request: &SnapshotWrite) -> Result<Vec<u8>, StorageError> {
        bincode::serde::encode_to_vec(request, bincode::config::standard())
            .map_err(|error| StorageError::Codec(error.to_string()))
    }

    fn decode(bytes: &[u8]) -> Result<SnapshotWrite, StorageError> {
        bincode::serde::decode_from_slice(bytes, bincode::config::standard())
            .map(|(request, _)| request)
            .map_err(|error| StorageError::Codec(error.to_string()))
    }

    fn validate(request: &SnapshotWrite) -> Result<(), StorageError> {
        if request.expected_revision.is_some() {
            return Err(StoreError::QueuedSnapshotRequiresUnconditionalWrite {
                record: request.record.clone(),
            }
            .into());
        }
        request.validate_persisted()?;
        Ok(())
    }

    /// 写入或替换一条普通快照；同一 RecordKey 保留最新请求，迟到同 ID 重试不倒退较新槽位。
    /// Enqueue or replace one ordinary snapshot; retries with the same request ID never overwrite a newer slot.
    pub async fn enqueue(&self, request: SnapshotWrite) -> Result<(), StorageError> {
        let mut outcomes = self.enqueue.submit(vec![Self::prepare(&request)?]).await?;
        outcomes.pop().unwrap_or(Ok(()))
    }

    /// 原子接收一批普通快照；与同一时刻的其他入队合并为一次写入和一次AOF确认。批内记录必须已经去重，任一请求存在幂等冲突时整批不写入。
    /// Atomically accept one snapshot batch, merged with concurrent enqueues into one write and one AOF
    /// acknowledgement. Records must be unique; any idempotency conflict aborts the whole batch without partial writes.
    pub async fn enqueue_multi(&self, requests: &[SnapshotWrite]) -> Result<(), StorageError> {
        if requests.is_empty() {
            return Ok(());
        }
        let mut records = HashSet::with_capacity(requests.len());
        let mut entries = Vec::with_capacity(requests.len());
        for request in requests {
            let entry = Self::prepare(request)?;
            if !records.insert(entry.member.clone()) {
                return Err(StorageError::BacklogProtocol(
                    "atomic snapshot batch contains duplicate records".to_string(),
                ));
            }
            entries.push(entry);
        }
        for outcome in self.enqueue.submit_atomic(entries).await? {
            outcome?;
        }
        Ok(())
    }

    /// 批量入队并返回逐条接受或幂等冲突结果；同批独立请求互不连坐。
    /// Enqueue a batch and return per-record acceptance or idempotency conflict outcomes.
    pub async fn enqueue_multi_outcomes(
        &self,
        requests: &[SnapshotWrite],
    ) -> Result<Vec<Result<(), StorageError>>, StorageError> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let entries = requests
            .iter()
            .map(Self::prepare)
            .collect::<Result<Vec<_>, _>>()?;
        self.enqueue.submit(entries).await
    }

    fn prepare(request: &SnapshotWrite) -> Result<EnqueueEntry, StorageError> {
        Self::validate(request)?;
        let member = Self::member(&request.record);
        Ok(EnqueueEntry {
            request_id: request.request_id.clone(),
            request_key: Self::request_key(&request.request_id),
            entry_key: Self::entry_key(&member),
            encoded: Self::encode(request)?,
            member,
        })
    }

    /// Read backlog depth, quarantined count, and the age of the oldest pending item without mutating the queue.
    pub async fn stats(&self) -> Result<RedisSnapshotBacklogStats, StorageError> {
        let now = Self::now_unix_ms()?;
        let mut connection = self.stats_connection.lock().await;
        let pending: i64 = redis::cmd("ZCARD")
            .arg(PENDING_KEY)
            .query_async(&mut *connection)
            .await?;
        let processing: i64 = redis::cmd("ZCARD")
            .arg(PROCESSING_KEY)
            .query_async(&mut *connection)
            .await?;
        let quarantined: i64 = redis::cmd("HLEN")
            .arg(QUARANTINE_PAYLOADS_KEY)
            .query_async(&mut *connection)
            .await?;
        let oldest_values: Vec<String> = redis::cmd("ZRANGE")
            .arg(PENDING_KEY)
            .arg(0)
            .arg(0)
            .arg("WITHSCORES")
            .query_async(&mut *connection)
            .await?;
        let pending = u64::try_from(pending)
            .map_err(|_| StorageError::BacklogProtocol("pending depth is negative".to_string()))?;
        let processing = u64::try_from(processing).map_err(|_| {
            StorageError::BacklogProtocol("processing depth is negative".to_string())
        })?;
        let quarantined = u64::try_from(quarantined).map_err(|_| {
            StorageError::BacklogProtocol("quarantine count is negative".to_string())
        })?;
        let oldest_pending_age_ms = match oldest_values.as_slice() {
            [] => None,
            [_, score] => {
                let score = score.parse::<i64>().map_err(|error| {
                    StorageError::BacklogProtocol(format!("invalid pending score: {error}"))
                })?;
                Some(now.saturating_sub(score).max(0) as u64)
            }
            _ => {
                return Err(StorageError::BacklogProtocol(
                    "ZRANGE returned an invalid score tuple".to_string(),
                ));
            }
        };
        Ok(RedisSnapshotBacklogStats {
            pending,
            processing,
            quarantined,
            oldest_pending_age_ms,
        })
    }

    /// 领取一条积压并设置 lease；会先把过期 lease 重新放回 pending，并自动隔离损坏载荷。
    /// Claim one backlog item with a lease; expired leases are reclaimed first and corrupt payloads are quarantined.
    pub async fn claim(&self, lease_ms: u64) -> Result<Option<SnapshotBacklogLease>, StorageError> {
        if lease_ms == 0 {
            return Err(StorageError::InvalidBacklogLease);
        }
        let lease_ms = Self::lease_length(lease_ms)?;
        let script = Script::new(CLAIM_SCRIPT);
        let mut connection = self.worker_connection.lock().await;
        for _ in 0..RECLAIM_LIMIT {
            let values: Vec<Vec<u8>> = script
                .key(PENDING_KEY)
                .key(PROCESSING_KEY)
                .key(LEASES_KEY)
                .key(LEASE_SEQUENCE_KEY)
                .arg(lease_ms)
                .arg(ENTRY_PREFIX)
                .arg(RECLAIM_LIMIT)
                .arg(REQUEST_PREFIX)
                .arg(self.request_retention_ms)
                .invoke_async(&mut *connection)
                .await?;
            if values.is_empty() {
                return Ok(None);
            }
            if values.len() != 3 {
                return Err(StorageError::BacklogProtocol(
                    "claim returned an invalid tuple".to_string(),
                ));
            }
            let member = String::from_utf8(values[0].clone())
                .map_err(|error| StorageError::BacklogProtocol(error.to_string()))?;
            let lease_id = String::from_utf8(values[1].clone())
                .map_err(|error| StorageError::BacklogProtocol(error.to_string()))?;
            let encoded = values[2].clone();
            match Self::decode_claimed_tuple(member, lease_id, encoded) {
                Ok(lease) => return Ok(Some(lease)),
                Err(bad) => {
                    let reason = bad.error.to_string();
                    tracing::error!(
                        member = %bad.member,
                        lease_id = %bad.lease_id,
                        error = %bad.error,
                        "quarantining corrupt snapshot backlog entry during claim"
                    );
                    Self::invoke_quarantine(
                        &mut connection,
                        self.max_quarantine_entries,
                        &[QuarantineTarget {
                            lease_id: &bad.lease_id,
                            member: &bad.member,
                            encoded: &bad.encoded,
                            request_id: bad.request_id.as_deref(),
                            fence_sequence: bad.fence_sequence,
                            reason: &reason,
                        }],
                    )
                    .await?;
                }
            }
        }
        Ok(None)
    }

    /// Claim up to `max_items` with one Redis script invocation; corrupt entries are isolated without losing sibling leases.
    pub async fn claim_multi(
        &self,
        lease_ms: u64,
        max_items: usize,
    ) -> Result<Vec<SnapshotBacklogLease>, StorageError> {
        let (leases, _) = self
            .claim_multi_with_quarantined(lease_ms, max_items)
            .await?;
        Ok(leases)
    }

    /// Claim up to `max_items` and also return the quarantine outcomes for any corrupt entries
    /// isolated during claim so workers can account for them in metrics.
    pub async fn claim_multi_with_quarantined(
        &self,
        lease_ms: u64,
        max_items: usize,
    ) -> Result<(Vec<SnapshotBacklogLease>, Vec<SnapshotBacklogAck>), StorageError> {
        if lease_ms == 0 {
            return Err(StorageError::InvalidBacklogLease);
        }
        if max_items == 0 {
            return Err(StorageError::BacklogProtocol(
                "batch claim size is zero".to_string(),
            ));
        }
        let lease_ms = Self::lease_length(lease_ms)?;
        let claim_limit = i64::try_from(max_items).map_err(|_| {
            StorageError::BacklogProtocol("batch claim size is too large".to_string())
        })?;
        let script = Script::new(CLAIM_MULTI_SCRIPT);
        let mut connection = self.worker_connection.lock().await;
        let values: Vec<Vec<u8>> = script
            .key(PENDING_KEY)
            .key(PROCESSING_KEY)
            .key(LEASES_KEY)
            .key(LEASE_SEQUENCE_KEY)
            .arg(lease_ms)
            .arg(ENTRY_PREFIX)
            .arg(RECLAIM_LIMIT)
            .arg(claim_limit)
            .arg(REQUEST_PREFIX)
            .arg(self.request_retention_ms)
            .invoke_async(&mut *connection)
            .await?;
        let (tuples, remainder) = values.as_chunks::<3>();
        if !remainder.is_empty() {
            return Err(StorageError::BacklogProtocol(
                "batch claim returned an invalid tuple list".to_string(),
            ));
        }
        let mut leases = Vec::with_capacity(values.len() / 3);
        let mut corrupt = Vec::new();
        for tuple in tuples {
            let member = String::from_utf8(tuple[0].clone())
                .map_err(|error| StorageError::BacklogProtocol(error.to_string()))?;
            let lease_id = String::from_utf8(tuple[1].clone())
                .map_err(|error| StorageError::BacklogProtocol(error.to_string()))?;
            let encoded = tuple[2].clone();
            match Self::decode_claimed_tuple(member, lease_id, encoded) {
                Ok(lease) => leases.push(lease),
                Err(bad) => {
                    tracing::error!(
                        member = %bad.member,
                        lease_id = %bad.lease_id,
                        error = %bad.error,
                        "quarantining corrupt snapshot backlog entry during batch claim"
                    );
                    let reason = bad.error.to_string();
                    corrupt.push((*bad, reason));
                }
            }
        }
        let mut claim_quarantined = Vec::new();
        if !corrupt.is_empty() {
            let targets = corrupt
                .iter()
                .map(|(bad, reason)| QuarantineTarget {
                    lease_id: &bad.lease_id,
                    member: &bad.member,
                    encoded: &bad.encoded,
                    request_id: bad.request_id.as_deref(),
                    fence_sequence: bad.fence_sequence,
                    reason,
                })
                .collect::<Vec<_>>();
            match Self::invoke_quarantine(&mut connection, self.max_quarantine_entries, &targets)
                .await
            {
                Ok(acks) => claim_quarantined = acks,
                Err(quarantine_error) => {
                    tracing::error!(
                        %quarantine_error,
                        corrupt_count = corrupt.len(),
                        "failed to quarantine corrupt snapshot backlog entries during batch claim"
                    );
                    if leases.is_empty() {
                        return Err(quarantine_error);
                    }
                }
            }
        }
        Ok((leases, claim_quarantined))
    }

    fn decode_claimed_tuple(
        member: String,
        lease_id: String,
        encoded: Vec<u8>,
    ) -> Result<SnapshotBacklogLease, Box<CorruptClaimedEntry>> {
        let (fence_sequence, request) = match Self::decode_entry(&encoded) {
            Ok(decoded) => decoded,
            Err(error) => {
                return Err(Box::new(CorruptClaimedEntry {
                    member,
                    lease_id,
                    encoded,
                    request_id: None,
                    fence_sequence: None,
                    error,
                }));
            }
        };
        if Self::member(&request.record) != member {
            return Err(Box::new(CorruptClaimedEntry {
                member,
                lease_id,
                encoded,
                request_id: Some(request.request_id),
                fence_sequence,
                error: StorageError::BacklogProtocol(
                    "claim record member does not match payload".to_string(),
                ),
            }));
        }
        Ok(SnapshotBacklogLease {
            request,
            fence_sequence,
            member,
            lease_id,
            encoded,
        })
    }

    /// 延长 lease，避免慢数据库写入期间被另一个消费者重新领取。
    /// Renew a lease so a slow database write is not reclaimed by another consumer.
    pub async fn renew(
        &self,
        lease: &SnapshotBacklogLease,
        lease_ms: u64,
    ) -> Result<bool, StorageError> {
        if lease_ms == 0 {
            return Err(StorageError::InvalidBacklogLease);
        }
        let lease_ms = Self::lease_length(lease_ms)?;
        let script = Script::new(RENEW_SCRIPT);
        let mut connection = self.worker_connection.lock().await;
        let result: i64 = script
            .key(PROCESSING_KEY)
            .key(LEASES_KEY)
            .arg(&lease.member)
            .arg(&lease.lease_id)
            .arg(lease_ms)
            .arg(ENTRY_PREFIX)
            .invoke_async(&mut *connection)
            .await?;
        Ok(result == 1)
    }

    /// ACK 成功写入；如果期间有更新快照，旧项不会删除新项，而是重新进入 pending。
    /// Acknowledge a successful write; a newer replacement stays pending instead of being deleted.
    pub async fn ack(
        &self,
        lease: &SnapshotBacklogLease,
    ) -> Result<SnapshotBacklogAck, StorageError> {
        let now = Self::now_unix_ms()?;
        let script = Script::new(ACK_SCRIPT);
        let mut connection = self.worker_connection.lock().await;
        let result: i64 = script
            .key(PROCESSING_KEY)
            .key(LEASES_KEY)
            .key(PENDING_KEY)
            .arg(&lease.lease_id)
            .arg(&lease.member)
            .arg(&lease.encoded)
            .arg(ENTRY_PREFIX)
            .arg(now)
            .invoke_async(&mut *connection)
            .await?;
        match result {
            0 => Ok(SnapshotBacklogAck::LeaseLost),
            1 => Ok(SnapshotBacklogAck::Removed),
            2 => Ok(SnapshotBacklogAck::Superseded),
            _ => Err(StorageError::BacklogProtocol(
                "ack returned an invalid status".to_string(),
            )),
        }
    }

    /// Acknowledge a committed lease batch in one Redis round trip.
    pub async fn ack_multi(
        &self,
        leases: &[SnapshotBacklogLease],
    ) -> Result<Vec<SnapshotBacklogAck>, StorageError> {
        if leases.is_empty() {
            return Ok(Vec::new());
        }
        let now = Self::now_unix_ms()?;
        let script = Script::new(ACK_MULTI_SCRIPT);
        let mut invocation = script.prepare_invoke();
        invocation
            .key(PROCESSING_KEY)
            .key(LEASES_KEY)
            .key(PENDING_KEY)
            .arg(ENTRY_PREFIX)
            .arg(now);
        for lease in leases {
            invocation
                .arg(&lease.lease_id)
                .arg(&lease.member)
                .arg(&lease.encoded);
        }
        let mut connection = self.worker_connection.lock().await;
        let values: Vec<i64> = invocation.invoke_async(&mut *connection).await?;
        if values.len() != leases.len() {
            return Err(StorageError::BacklogProtocol(
                "batch ack returned an invalid result count".to_string(),
            ));
        }
        values
            .into_iter()
            .map(|result| match result {
                0 => Ok(SnapshotBacklogAck::LeaseLost),
                1 => Ok(SnapshotBacklogAck::Removed),
                2 => Ok(SnapshotBacklogAck::Superseded),
                _ => Err(StorageError::BacklogProtocol(
                    "batch ack returned an invalid status".to_string(),
                )),
            })
            .collect()
    }

    /// 主动释放 lease，通常用于数据库写入失败后的快速重试；失败时也会等待 lease 过期自动恢复。
    /// Release a lease for immediate retry after a database failure; expiry remains the fallback.
    pub async fn release(&self, lease: &SnapshotBacklogLease) -> Result<bool, StorageError> {
        let now = Self::now_unix_ms()?;
        let script = Script::new(RELEASE_SCRIPT);
        let mut connection = self.worker_connection.lock().await;
        let result: i64 = script
            .key(PROCESSING_KEY)
            .key(LEASES_KEY)
            .key(PENDING_KEY)
            .arg(&lease.member)
            .arg(&lease.lease_id)
            .arg(now)
            .arg(ENTRY_PREFIX)
            .invoke_async(&mut *connection)
            .await?;
        Ok(result == 1)
    }

    /// Release a failed lease batch for immediate retry in one Redis round trip.
    pub async fn release_multi(
        &self,
        leases: &[SnapshotBacklogLease],
    ) -> Result<Vec<bool>, StorageError> {
        if leases.is_empty() {
            return Ok(Vec::new());
        }
        let now = Self::now_unix_ms()?;
        let script = Script::new(RELEASE_MULTI_SCRIPT);
        let mut invocation = script.prepare_invoke();
        invocation
            .key(PROCESSING_KEY)
            .key(LEASES_KEY)
            .key(PENDING_KEY)
            .arg(ENTRY_PREFIX)
            .arg(now);
        for lease in leases {
            invocation.arg(&lease.member).arg(&lease.lease_id);
        }
        let mut connection = self.worker_connection.lock().await;
        let values: Vec<i64> = invocation.invoke_async(&mut *connection).await?;
        if values.len() != leases.len() {
            return Err(StorageError::BacklogProtocol(
                "batch release returned an invalid result count".to_string(),
            ));
        }
        Ok(values.into_iter().map(|value| value == 1).collect())
    }

    /// 隔离永久无法落库的坏条目并保留原始载荷；先完成有界隔离写入再释放租约，若同键已有更新则保留新条目继续落库。
    /// Quarantine permanently unpersistable entries while preserving raw bytes; bounded quarantine writes complete
    /// before clearing the lease so any OOM leaves lease recovery intact and any newer snapshot remains pending.
    pub async fn quarantine_multi(
        &self,
        entries: &[(&SnapshotBacklogLease, &str)],
    ) -> Result<Vec<SnapshotBacklogAck>, StorageError> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let targets = entries
            .iter()
            .map(|(lease, reason)| QuarantineTarget {
                lease_id: &lease.lease_id,
                member: &lease.member,
                encoded: &lease.encoded,
                request_id: Some(lease.request.request_id.as_str()),
                fence_sequence: lease.fence_sequence,
                reason,
            })
            .collect::<Vec<_>>();
        let mut connection = self.worker_connection.lock().await;
        Self::invoke_quarantine(&mut connection, self.max_quarantine_entries, &targets).await
    }

    async fn invoke_quarantine(
        connection: &mut ConnectionManager,
        max_entries: usize,
        entries: &[QuarantineTarget<'_>],
    ) -> Result<Vec<SnapshotBacklogAck>, StorageError> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let now = Self::now_unix_ms()?;
        let max_entries = i64::try_from(max_entries).unwrap_or(i64::MAX);
        let script = Script::new(QUARANTINE_MULTI_SCRIPT);
        let mut invocation = script.prepare_invoke();
        invocation
            .key(PROCESSING_KEY)
            .key(LEASES_KEY)
            .key(PENDING_KEY)
            .key(QUARANTINE_PAYLOADS_KEY)
            .key(QUARANTINE_META_KEY)
            .key(QUARANTINE_SEQUENCE_KEY)
            .key(QUARANTINE_ORDER_KEY)
            .arg(ENTRY_PREFIX)
            .arg(now)
            .arg(max_entries);
        for entry in entries {
            let meta = serde_json::json!({
                "member": entry.member,
                "request_id": entry.request_id,
                "fence_sequence": entry.fence_sequence,
                "quarantined_at_unix_ms": now,
                "reason": entry.reason,
            })
            .to_string();
            invocation
                .arg(entry.lease_id)
                .arg(entry.member)
                .arg(entry.encoded)
                .arg(meta);
        }
        let mut values: Vec<i64> = invocation.invoke_async(connection).await?;
        if values.len() != entries.len() + 1 {
            return Err(StorageError::BacklogProtocol(
                "batch quarantine returned an invalid result count".to_string(),
            ));
        }
        let evicted_count = values.pop().unwrap_or(0);
        if evicted_count > 0 {
            tracing::warn!(
                evicted_count,
                max_entries,
                "evicted oldest quarantined snapshot backlog entries due to FIFO capacity limit"
            );
        }
        values
            .into_iter()
            .map(|result| match result {
                0 => Ok(SnapshotBacklogAck::LeaseLost),
                1 => Ok(SnapshotBacklogAck::Removed),
                2 => Ok(SnapshotBacklogAck::Superseded),
                _ => Err(StorageError::BacklogProtocol(
                    "batch quarantine returned an invalid status".to_string(),
                )),
            })
            .collect()
    }

    /// 读取已隔离的坏条目数量，供巡检与验收断言使用。
    /// Count quarantined entries without mutating the backlog.
    pub async fn quarantined_count(&self) -> Result<u64, StorageError> {
        let mut connection = self.stats_connection.lock().await;
        let count: i64 = redis::cmd("HLEN")
            .arg(QUARANTINE_PAYLOADS_KEY)
            .query_async(&mut *connection)
            .await?;
        u64::try_from(count)
            .map_err(|_| StorageError::BacklogProtocol("quarantine count is negative".to_string()))
    }
}

struct Sha1 {
    state: [u32; 5],
    buffer: [u8; 64],
    buffer_len: usize,
    total_len: u64,
}

impl Sha1 {
    const fn new() -> Self {
        Self {
            state: [
                0x6745_2301,
                0xEFCD_AB89,
                0x98BA_DCFE,
                0x1032_5476,
                0xC3D2_E1F0,
            ],
            buffer: [0u8; 64],
            buffer_len: 0,
            total_len: 0,
        }
    }

    fn update(&mut self, mut data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len() as u64);
        if self.buffer_len > 0 {
            let take = (64 - self.buffer_len).min(data.len());
            self.buffer[self.buffer_len..self.buffer_len + take].copy_from_slice(&data[..take]);
            self.buffer_len += take;
            data = &data[take..];
            if self.buffer_len == 64 {
                let block = self.buffer;
                self.compress(&block);
                self.buffer_len = 0;
            }
        }
        let (chunks, remainder) = data.as_chunks::<64>();
        for chunk in chunks {
            self.compress(chunk);
        }
        if !remainder.is_empty() {
            self.buffer[..remainder.len()].copy_from_slice(remainder);
            self.buffer_len = remainder.len();
        }
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 80];
        for (i, word) in w[..16].iter_mut().enumerate() {
            let j = i * 4;
            *word = u32::from_be_bytes([block[j], block[j + 1], block[j + 2], block[j + 3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = self.state;
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC_u32),
                _ => (b ^ c ^ d, 0xCA62_C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
    }

    fn finish_hex(mut self) -> String {
        let bit_len = self.total_len.wrapping_mul(8);
        self.buffer[self.buffer_len] = 0x80;
        self.buffer_len += 1;
        if self.buffer_len > 56 {
            self.buffer[self.buffer_len..64].fill(0);
            let block = self.buffer;
            self.compress(&block);
            self.buffer_len = 0;
        }
        self.buffer[self.buffer_len..56].fill(0);
        self.buffer[56..64].copy_from_slice(&bit_len.to_be_bytes());
        let block = self.buffer;
        self.compress(&block);
        format!(
            "{:08x}{:08x}{:08x}{:08x}{:08x}",
            self.state[0], self.state[1], self.state[2], self.state[3], self.state[4]
        )
    }
}

/// Dependency-free RFC 3174 SHA-1 lowercase hex digest matching Redis Lua `redis.sha1hex`.
pub(crate) fn sha1_hex(data: &[u8]) -> String {
    let mut hasher = Sha1::new();
    hasher.update(data);
    hasher.finish_hex()
}

fn bincode_request_id_end(body: &[u8]) -> Option<usize> {
    if body.len() < 2 {
        return None;
    }
    let (id_len, id_pos) = match body[0] {
        0 => return None,
        b @ 1..=250 => (usize::from(b), 1_usize),
        251 => {
            if body.len() < 4 {
                return None;
            }
            (usize::from(u16::from_le_bytes([body[1], body[2]])), 3_usize)
        }
        252 => {
            if body.len() < 6 {
                return None;
            }
            (
                u32::from_le_bytes([body[1], body[2], body[3], body[4]]) as usize,
                5_usize,
            )
        }
        _ => return None,
    };
    let end = id_pos.checked_add(id_len)?;
    if id_len == 0 || end > body.len() {
        return None;
    }
    Some(end)
}

/// Compute the 40-char lowercase hex SHA-1 fingerprint of `request` matching Lua `parse_entry`:
/// hashes the bincode-encoded bytes of `SnapshotWrite` immediately after the leading `request_id` string.
pub(crate) fn snapshot_write_fingerprint(request: &SnapshotWrite) -> Result<String, StorageError> {
    let encoded = RedisSnapshotBacklog::encode(request)?;
    let body_offset = bincode_request_id_end(&encoded).ok_or_else(|| {
        StorageError::BacklogProtocol(
            "encoded snapshot write has invalid request_id prefix".to_string(),
        )
    })?;
    Ok(sha1_hex(&encoded[body_offset..]))
}

#[cfg(test)]
mod entry_format_tests {
    use super::*;

    fn write() -> SnapshotWrite {
        SnapshotWrite {
            request_id: "request-1".to_string(),
            record: RecordKey::new("player", "1").unwrap(),
            schema: "player.snapshot".to_string(),
            schema_version: 1,
            payload: b"payload:with:colons".to_vec(),
            expected_revision: None,
            updated_at_unix_ms: 7,
        }
    }

    #[test]
    fn sequenced_and_legacy_entries_both_decode() {
        let encoded = RedisSnapshotBacklog::encode(&write()).unwrap();
        assert_ne!(
            encoded[0], 0,
            "legacy entries never start with the sequenced tag"
        );
        assert_eq!(
            RedisSnapshotBacklog::decode_entry(&encoded).unwrap(),
            (None, write())
        );
        let mut sequenced = b"\0Q1:1789825591256123:".to_vec();
        sequenced.extend_from_slice(&encoded);
        assert_eq!(
            RedisSnapshotBacklog::decode_entry(&sequenced).unwrap(),
            (Some(1_789_825_591_256_123), write())
        );
    }

    #[test]
    fn malformed_sequenced_entries_are_rejected() {
        let encoded = RedisSnapshotBacklog::encode(&write()).unwrap();
        for prefix in [
            b"\0Q1:".to_vec(),
            b"\0Q1:12a:".to_vec(),
            b"\0Q1:99999999999999999999:".to_vec(),
        ] {
            let mut entry = prefix;
            entry.extend_from_slice(&encoded);
            assert!(RedisSnapshotBacklog::decode_entry(&entry).is_err());
        }
    }

    #[test]
    fn backlog_validate_rejects_nul_empty_schema_and_overflow_timestamps_before_enqueue() {
        let mut ok_zero_bytes = write();
        ok_zero_bytes.payload = vec![0, 1, 0, 2];
        assert!(RedisSnapshotBacklog::prepare(&ok_zero_bytes).is_ok());

        let mut empty_schema = write();
        empty_schema.schema = "  ".to_string();
        assert!(matches!(
            RedisSnapshotBacklog::prepare(&empty_schema),
            Err(StorageError::Core(StoreError::InvalidField(
                "schema is empty"
            )))
        ));

        let mut nul_schema = write();
        nul_schema.schema = "player\0bad".to_string();
        assert!(matches!(
            RedisSnapshotBacklog::prepare(&nul_schema),
            Err(StorageError::Core(StoreError::InvalidField(
                "schema contains NUL"
            )))
        ));

        let mut nul_request = write();
        nul_request.request_id = "req\0bad".to_string();
        assert!(matches!(
            RedisSnapshotBacklog::prepare(&nul_request),
            Err(StorageError::Core(StoreError::InvalidField(
                "request_id contains NUL"
            )))
        ));

        let mut overflow_ts = write();
        overflow_ts.updated_at_unix_ms = (i64::MAX as u64) + 1;
        assert!(matches!(
            RedisSnapshotBacklog::prepare(&overflow_ts),
            Err(StorageError::Core(StoreError::InvalidField(
                "updated_at_unix_ms exceeds i64::MAX"
            )))
        ));
    }

    #[test]
    fn bincode_request_id_prefix_matches_lua_varint_parser_for_short_and_long_ids() {
        for len in [1_usize, 36, 250, 300] {
            let mut item = write();
            item.request_id = "r".repeat(len);
            let encoded = RedisSnapshotBacklog::encode(&item).unwrap();
            let (parsed_len, id_start) = match encoded[0] {
                b @ 1..=250 => (usize::from(b), 1_usize),
                251 => (
                    usize::from(u16::from_le_bytes([encoded[1], encoded[2]])),
                    3_usize,
                ),
                other => panic!("unexpected varint tag {other}"),
            };
            assert_eq!(parsed_len, len);
            assert_eq!(
                &encoded[id_start..id_start + parsed_len],
                item.request_id.as_bytes()
            );
        }
    }

    #[test]
    fn bincode_request_id_end_handles_varints_and_malformed_prefixes() {
        assert_eq!(bincode_request_id_end(&[]), None);
        assert_eq!(bincode_request_id_end(&[1]), None);
        assert_eq!(bincode_request_id_end(&[0, 1]), None);
        assert_eq!(bincode_request_id_end(&[2, b'a', b'b', 0]), Some(3));
        // 251 (u16 LE) truncated & valid & id_len == 0 & overflow
        assert_eq!(bincode_request_id_end(&[251, 1, 0]), None);
        assert_eq!(bincode_request_id_end(&[251, 0, 0, 1]), None);
        let mut u16_encoded = vec![251, 4, 1]; // 260 LE
        u16_encoded.extend_from_slice(&[b'x'; 260]);
        assert_eq!(bincode_request_id_end(&u16_encoded), Some(263));
        // 252 (u32 LE) truncated & valid
        assert_eq!(bincode_request_id_end(&[252, 1, 0, 0, 0]), None);
        let mut u32_encoded = vec![252, 2, 0, 0, 0];
        u32_encoded.extend_from_slice(b"ab");
        assert_eq!(bincode_request_id_end(&u32_encoded), Some(7));
        // 253 unsupported varint
        assert_eq!(bincode_request_id_end(&[253, 1, 0, 0, 0, 0, 0, 0, 0]), None);

        let mut long_id_write = write();
        long_id_write.request_id = "k".repeat(260);
        let fp = snapshot_write_fingerprint(&long_id_write).unwrap();
        assert_eq!(fp.len(), 40);
    }

    #[test]
    fn decode_claimed_tuple_reports_corrupt_bincode_and_member_mismatch() {
        let err = RedisSnapshotBacklog::decode_claimed_tuple(
            "m-corrupt".into(),
            "1".into(),
            b"not-valid-bincode".to_vec(),
        )
        .unwrap_err();
        assert!(err.request_id.is_none());

        let w = write();
        let encoded = RedisSnapshotBacklog::encode(&w).unwrap();
        let mismatch = RedisSnapshotBacklog::decode_claimed_tuple(
            "wrong:member:name".into(),
            "2".into(),
            encoded,
        )
        .unwrap_err();
        assert_eq!(mismatch.request_id.as_deref(), Some("request-1"));
        assert!(matches!(mismatch.error, StorageError::BacklogProtocol(_)));
    }
}
