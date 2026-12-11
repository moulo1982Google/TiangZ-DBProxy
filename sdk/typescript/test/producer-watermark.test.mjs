import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  ComputeProducerMultiTransactionDigest,
  ComputeProducerSkipDigest,
  DBPROXY_PRODUCER_OPERATION_ID_PREFIX,
  DBPROXY_PRODUCER_WATERMARK_CAPABILITY,
  DBPROXY_PROTOCOL_FINGERPRINT,
  DBPROXY_PROTOCOL_VERSION,
  DbProxyClient,
  DbProxyErrorCode,
  DbProxyRemoteError,
  FormatDigestHex,
  FormatProducerOperationId,
  IsReservedProducerOperationId,
  ParseDigestHex,
  ParseProducerOperationId,
} from "../dist/index.js";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..", "..");

function sampleWrites() {
  return [
    {
      record: { namespace: "wallet", key: "p1" },
      schema: "account.v1",
      schemaVersion: 2,
      expectedRevision: 0n,
      payload: new Uint8Array([0x67, 0x6f, 0x6c, 0x64, 0x3d, 0x31, 0x30, 0x30, 0x00]),
      updatedAtUnixMs: 1_700_000_000_001n,
    },
    {
      record: { namespace: "bag", key: "p2-\u4e2d\u6587" },
      schema: "account.v1",
      schemaVersion: 2,
      expectedRevision: 0n,
      payload: new Uint8Array([0x73, 0x77, 0x6f, 0x72, 0x64, 0x3d, 0x31]),
      updatedAtUnixMs: 1_700_000_000_001n,
    },
  ];
}

test("producer watermark digest matches Node SHA-256 and works without TextEncoder", () => {
  const originalTextEncoder = globalThis.TextEncoder;
  try {
    // 模拟裸 V8 宿主无 TextEncoder 环境。
    globalThis.TextEncoder = undefined;
    const writes = sampleWrites();
    const result = Buffer.from("ok-result", "utf8");
    const d1 = ComputeProducerMultiTransactionDigest(writes, new Uint8Array(result));
    const d2 = ComputeProducerMultiTransactionDigest([writes[1], writes[0]], new Uint8Array(result));
    assert.equal(d1.hex, d2.hex);
    assert.equal(d1.bytes.byteLength, 32);
    assert.deepEqual(ParseDigestHex(d1.hex), d1.bytes);
    assert.equal(FormatDigestHex(d1.bytes), d1.hex);

    // 用独立 Node crypto 按规范二进制布局重算，确保纯 TS SHA-256 实现与 Rust sha2 逐字节一致。
    const u32 = (n) => {
      const b = Buffer.alloc(4);
      b.writeUInt32BE(n, 0);
      return b;
    };
    const u64 = (n) => {
      const b = Buffer.alloc(8);
      b.writeBigUInt64BE(n, 0);
      return b;
    };
    const lp = (buf) => Buffer.concat([u32(buf.byteLength), buf]);
    const h = createHash("sha256");
    h.update(Buffer.from("tz.dbproxy.producer_digest.v1\0", "ascii"));
    h.update(lp(Buffer.from("apply_multi_transaction", "ascii")));
    h.update(u32(2));
    // bag < wallet in UTF-8 byte order
    for (const w of [writes[1], writes[0]]) {
      h.update(lp(Buffer.from(w.record.namespace, "utf8")));
      h.update(lp(Buffer.from(w.record.key, "utf8")));
      h.update(lp(Buffer.from(w.schema, "utf8")));
      h.update(u32(w.schemaVersion));
      h.update(u64(w.expectedRevision));
      h.update(lp(Buffer.from(w.payload)));
      h.update(u64(w.updatedAtUnixMs));
    }
    h.update(lp(result));
    assert.equal(d1.hex, h.digest("hex"));

    const skipDigest = ComputeProducerSkipDigest("cancelled");
    assert.equal(skipDigest.bytes.byteLength, 32);
    assert.equal(FormatProducerOperationId("prod-1_a.b", 2n, 42n), "tz:ps:v1:prod-1_a.b:2:42");
    assert.deepEqual(ParseProducerOperationId("tz:ps:v1:prod-1_a.b:2:42"), {
      producerId: "prod-1_a.b",
      epoch: 2n,
      seq: 42n,
    });
    assert.equal(IsReservedProducerOperationId("tz:ps:v1:prod:1:1"), true);
    assert.equal(IsReservedProducerOperationId("normal-op-1"), false);
  } finally {
    globalThis.TextEncoder = originalTextEncoder;
  }
});

test("SDK validates producer inputs, isolates defensive copies, rejects reserved legacy ops and missing capability", async () => {
  const unsupportedClient = new DbProxyClient({ supportsProducerWatermark: false });
  assert.throws(
    () =>
      unsupportedClient.OpenProducerStream({
        producerId: "p1",
        ownerEpoch: 1n,
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );

  // 旧入口显式拒绝保留前缀 tz:ps:v1:
  const legacyClient = new DbProxyClient({
    applyMultiTransaction: async () => assert.fail("must not reach transport"),
    loadMultiTransaction: async () => assert.fail("must not reach transport"),
    commitRecords: async () => assert.fail("must not reach transport"),
  });
  const reservedOp = `${DBPROXY_PRODUCER_OPERATION_ID_PREFIX}p1:1:1`;
  assert.throws(
    () =>
      legacyClient.ApplyMultiTransaction({
        operationId: reservedOp,
        writes: sampleWrites(),
        result: new Uint8Array([1]),
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.InvalidRequest,
  );
  assert.throws(
    () => legacyClient.LoadMultiTransaction(reservedOp, [{ namespace: "wallet", key: "p1" }]),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.InvalidRequest,
  );
  assert.throws(
    () =>
      legacyClient.CommitRecords({
        operationId: reservedOp,
        writes: sampleWrites(),
        result: new Uint8Array([1]),
        appends: [],
        outboxEvents: [],
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.InvalidRequest,
  );

  // 防御性深拷贝 + 孤立代理项 / NUL / i64::MAX / 错误摘要校验。
  let capturedWrite;
  const returnedBytes = new Uint8Array([7, 8, 9]);
  const client = new DbProxyClient({
    supportsProducerWatermark: true,
    writeProducerMultiTransaction: async (req) => {
      capturedWrite = req;
      return {
        operationId: FormatProducerOperationId(req.producerId, req.epoch, req.seq),
        status: "applied",
        records: req.writes.map((w) => ({ record: w.record, newRevision: w.expectedRevision + 1n })),
        result: returnedBytes,
      };
    },
    skipProducerStreamSeq: async (req) => ({
      operationId: FormatProducerOperationId(req.producerId, req.epoch, req.seq),
      status: "skipped",
      skipReason: req.reason,
    }),
  });

  const payload = new Uint8Array([1, 2, 3]);
  const resultBuf = new Uint8Array([4, 5, 6]);
  const req = {
    producerId: "copy-prod",
    ownerEpoch: 1n,
    epoch: 1n,
    seq: 1n,
    writes: [
      {
        record: { namespace: "acct", key: "u1" },
        schema: "acct.v1",
        schemaVersion: 1,
        expectedRevision: 0n,
        payload,
        updatedAtUnixMs: 10n,
      },
    ],
    result: resultBuf,
  };
  const digest = ComputeProducerMultiTransactionDigest(req.writes, req.result).bytes;
  const pending = client.WriteProducerMultiTransaction({ ...req, requestDigest: digest });
  payload[0] = 99;
  resultBuf[0] = 88;
  digest[0] ^= 0xff;
  const out = await pending;
  assert.equal(capturedWrite.writes[0].payload[0], 1);
  assert.equal(capturedWrite.result[0], 4);
  returnedBytes[0] = 55;
  assert.equal(out.status, "applied");
  assert.equal(out.result[0], 7);

  // 非法输入：冒号、NUL、孤立代理项、超 i64::MAX、0n、错误摘要。
  assert.throws(() => FormatProducerOperationId("bad:id", 1n, 1n), TypeError);
  assert.throws(() => FormatProducerOperationId("bad\u0000id", 1n, 1n), TypeError);
  assert.throws(() => FormatProducerOperationId("ok", 0n, 1n), RangeError);
  assert.throws(() => FormatProducerOperationId("ok", 1n, 0x8000_0000_0000_0000n), RangeError);
  assert.throws(
    () =>
      client.SkipProducerStreamSeq({
        producerId: "copy-prod",
        ownerEpoch: 1n,
        epoch: 1n,
        seq: 2n,
        reason: "bad-\ud800-surrogate",
      }),
    TypeError,
  );
  assert.throws(
    () =>
      client.WriteProducerMultiTransaction({
        ...req,
        requestDigest: new Uint8Array(32),
      }),
    /requestDigest does not match/,
  );
});

// ================= 最小 Wire Protobuf 编解码器（仅用于真实 TCP 端到端测试） =================

function encodeVarint(value) {
  let v = BigInt(value);
  if (v < 0n) v = BigInt.asUintN(64, v);
  const out = [];
  while (v >= 0x80n) {
    out.push(Number((v & 0x7fn) | 0x80n));
    v >>= 7n;
  }
  out.push(Number(v));
  return Uint8Array.from(out);
}

function concatBytes(parts) {
  let len = 0;
  for (const p of parts) len += p.byteLength;
  const out = new Uint8Array(len);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
}

function fieldVarint(num, value) {
  return concatBytes([encodeVarint((num << 3) | 0), encodeVarint(value)]);
}

function fieldBytes(num, bytes) {
  const buf = bytes instanceof Uint8Array ? bytes : Buffer.from(bytes, "utf8");
  return concatBytes([encodeVarint((num << 3) | 2), encodeVarint(buf.byteLength), buf]);
}

function fieldString(num, text) {
  return fieldBytes(num, Buffer.from(text, "utf8"));
}

function decodeVarint(buf, offset) {
  let value = 0n;
  let shift = 0n;
  let pos = offset;
  while (pos < buf.byteLength) {
    const b = buf[pos++];
    value |= BigInt(b & 0x7f) << shift;
    if ((b & 0x80) === 0) return { value, next: pos };
    shift += 7n;
  }
  throw new Error("truncated varint");
}

function decodeFields(buf) {
  const fields = new Map();
  let pos = 0;
  while (pos < buf.byteLength) {
    const tag = decodeVarint(buf, pos);
    pos = tag.next;
    const fieldNum = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    let val;
    if (wireType === 0) {
      const r = decodeVarint(buf, pos);
      pos = r.next;
      val = r.value;
    } else if (wireType === 2) {
      const len = decodeVarint(buf, pos);
      pos = len.next;
      const end = pos + Number(len.value);
      val = buf.subarray(pos, end);
      pos = end;
    } else {
      throw new Error(`unsupported wireType ${wireType}`);
    }
    const list = fields.get(fieldNum) ?? [];
    list.push(val);
    fields.set(fieldNum, list);
  }
  return fields;
}

const firstVarint = (f, n, def = 0n) => (f.get(n)?.[0] ?? def);
const firstBytes = (f, n) => f.get(n)?.[0] ?? new Uint8Array(0);
const firstString = (f, n) => Buffer.from(firstBytes(f, n)).toString("utf8");

function encodeRecordKey(record) {
  return concatBytes([fieldString(1, record.namespace), fieldString(2, record.key)]);
}

function decodeRecordKey(buf) {
  const f = decodeFields(buf);
  return { namespace: firstString(f, 1), key: firstString(f, 2) };
}

function encodeTransactionalRecordWrite(w) {
  const parts = [
    fieldBytes(1, encodeRecordKey(w.record)),
    fieldString(2, w.schema),
  ];
  if (w.schemaVersion !== 0) parts.push(fieldVarint(3, w.schemaVersion));
  if (w.expectedRevision !== 0n) parts.push(fieldVarint(4, w.expectedRevision));
  if (w.payload.byteLength > 0) parts.push(fieldBytes(5, w.payload));
  if (w.updatedAtUnixMs !== 0n) parts.push(fieldVarint(6, w.updatedAtUnixMs));
  return concatBytes(parts);
}

function decodeRecordReceipt(buf) {
  const f = decodeFields(buf);
  return {
    record: decodeRecordKey(firstBytes(f, 1)),
    newRevision: firstVarint(f, 2),
  };
}

function decodeRpcError(buf) {
  const f = decodeFields(buf);
  const code = Number(firstVarint(f, 1));
  const message = firstString(f, 2);
  const actualRevision = f.has(3) ? firstVarint(f, 3) : undefined;
  return new DbProxyRemoteError(code, message, actualRevision);
}

function decodeStatus(code) {
  if (code === 1n) return "applied";
  if (code === 2n) return "duplicate";
  if (code === 3n) return "skipped";
  throw new Error(`unknown status ${code}`);
}

class RealTcpWireTransport {
  constructor(socket, serverCapabilities) {
    this.socket = socket;
    this.nextRpcId = 1n;
    this.buffer = Buffer.alloc(0);
    this.pending = new Map();
    this.supportsProducerWatermark = serverCapabilities.includes(DBPROXY_PRODUCER_WATERMARK_CAPABILITY);
    this.supportsOutboxRelay = true;
    this.socket.on("data", (chunk) => this.#onData(chunk));
    this.socket.on("error", (err) => this.#failAll(err));
    this.socket.on("close", () => this.#failAll(new Error("connection closed")));
  }

  static async connect(host, port, authToken, requiredCapabilities = []) {
    const socket = net.createConnection({ host, port });
    await new Promise((resolve, reject) => {
      socket.once("connect", resolve);
      socket.once("error", reject);
    });
    const helloParts = [
      fieldVarint(1, DBPROXY_PROTOCOL_VERSION),
      fieldString(2, DBPROXY_PROTOCOL_FINGERPRINT),
      fieldString(3, authToken),
      fieldString(4, "ts-sdk-e2e"),
      fieldString(5, DBPROXY_PRODUCER_WATERMARK_CAPABILITY),
    ];
    for (const cap of requiredCapabilities) {
      helloParts.push(fieldString(6, cap));
    }
    const clientFrame = fieldBytes(1, concatBytes(helloParts));
    const header = Buffer.alloc(4);
    header.writeUInt32BE(clientFrame.byteLength, 0);
    socket.write(Buffer.concat([header, Buffer.from(clientFrame)]));

    const frame = await new Promise((resolve, reject) => {
      let acc = Buffer.alloc(0);
      const onData = (chunk) => {
        acc = Buffer.concat([acc, chunk]);
        if (acc.byteLength < 4) return;
        const len = acc.readUInt32BE(0);
        if (acc.byteLength < 4 + len) return;
        socket.off("data", onData);
        socket.off("error", reject);
        resolve(acc.subarray(4, 4 + len));
      };
      socket.on("data", onData);
      socket.once("error", reject);
    });
    const sf = decodeFields(frame);
    const helloFields = decodeFields(firstBytes(sf, 1));
    const accepted = firstVarint(helloFields, 3) === 1n;
    if (!accepted) {
      socket.destroy();
      throw decodeRpcError(firstBytes(helloFields, 4));
    }
    const caps = (helloFields.get(6) ?? []).map((b) => Buffer.from(b).toString("utf8"));
    return new RealTcpWireTransport(socket, caps);
  }

  close() {
    this.socket.destroy();
  }

  #failAll(err) {
    for (const [, waiter] of this.pending) waiter.reject(err);
    this.pending.clear();
  }

  #onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (this.buffer.byteLength >= 4) {
      const len = this.buffer.readUInt32BE(0);
      if (this.buffer.byteLength < 4 + len) break;
      const payload = this.buffer.subarray(4, 4 + len);
      this.buffer = this.buffer.subarray(4 + len);
      const sf = decodeFields(payload);
      const resp = decodeFields(firstBytes(sf, 2));
      const rpcId = firstVarint(resp, 1);
      const waiter = this.pending.get(rpcId);
      if (!waiter) continue;
      this.pending.delete(rpcId);
      if (resp.has(2)) {
        waiter.reject(decodeRpcError(firstBytes(resp, 2)));
      } else {
        waiter.resolve(resp);
      }
    }
  }

  sendRawRequest(bodyFieldNum, bodyBytes) {
    const rpcId = this.nextRpcId++;
    const env = concatBytes([fieldVarint(1, rpcId), fieldBytes(bodyFieldNum, bodyBytes)]);
    const frame = fieldBytes(2, env);
    const header = Buffer.alloc(4);
    header.writeUInt32BE(frame.byteLength, 0);
    return new Promise((resolve, reject) => {
      this.pending.set(rpcId, { resolve, reject });
      this.socket.write(Buffer.concat([header, Buffer.from(frame)]));
    });
  }

  async openProducerStream(req) {
    const parts = [fieldString(1, req.producerId), fieldVarint(2, req.ownerEpoch)];
    if (req.maxUnackedWindow !== undefined) parts.push(fieldVarint(3, req.maxUnackedWindow));
    if (req.enforcementMode !== undefined) {
      parts.push(fieldVarint(4, req.enforcementMode === "observe_only" ? 2 : 1));
    }
    if (req.streamEra !== undefined) parts.push(fieldVarint(5, req.streamEra));
    const resp = await this.sendRawRequest(24, concatBytes(parts));
    const reply = decodeFields(firstBytes(resp, 24));
    const s = decodeFields(firstBytes(reply, 1));
    return {
      producerId: firstString(s, 1),
      ownerEpoch: firstVarint(s, 2),
      activeEpoch: firstVarint(s, 3),
      retiredThrough: firstVarint(s, 4),
      observedRetiredThrough: firstVarint(s, 5),
      sealedMaxEpoch: firstVarint(s, 6),
      maxUnackedWindow: firstVarint(s, 7),
      enforcementMode: firstVarint(s, 8) === 2n ? "observe_only" : "enforce",
      highestRecordedSeq: firstVarint(s, 9),
      streamEra: s.has(10) ? firstVarint(s, 10) : 1n,
    };
  }

  async writeProducerMultiTransaction(req) {
    const parts = [
      fieldString(1, req.producerId),
      fieldVarint(2, req.ownerEpoch),
      fieldVarint(3, req.epoch),
      fieldVarint(4, req.seq),
      fieldBytes(5, req.requestDigest),
      ...req.writes.map((w) => fieldBytes(6, encodeTransactionalRecordWrite(w))),
    ];
    if (req.result.byteLength > 0) parts.push(fieldBytes(7, req.result));
    if (req.streamEra !== undefined) parts.push(fieldVarint(9, req.streamEra));
    const resp = await this.sendRawRequest(25, concatBytes(parts));
    const r = decodeFields(firstBytes(resp, 25));
    const status = decodeStatus(firstVarint(r, 2));
    if (status === "skipped") {
      return { operationId: firstString(r, 1), status: "skipped", skipReason: firstString(r, 5) };
    }
    return {
      operationId: firstString(r, 1),
      status,
      records: (r.get(3) ?? []).map(decodeRecordReceipt),
      result: new Uint8Array(firstBytes(r, 4)),
    };
  }

  async getProducerStreamResult(req) {
    const parts = [fieldString(1, req.producerId), fieldVarint(2, req.epoch), fieldVarint(3, req.seq)];
    if (req.ownerEpoch !== undefined) parts.push(fieldVarint(4, req.ownerEpoch));
    if (req.streamEra !== undefined) parts.push(fieldVarint(5, req.streamEra));
    const resp = await this.sendRawRequest(26, concatBytes(parts));
    const reply = decodeFields(firstBytes(resp, 26));
    if (!reply.has(1)) return undefined;
    const r = decodeFields(firstBytes(reply, 1));
    const status = decodeStatus(firstVarint(r, 7));
    const base = {
      operationId: firstString(r, 1),
      producerId: firstString(r, 2),
      epoch: firstVarint(r, 3),
      seq: firstVarint(r, 4),
      opKind: firstString(r, 5),
      requestDigest: new Uint8Array(firstBytes(r, 6)),
    };
    if (status === "skipped") {
      return { ...base, status: "skipped", skipReason: firstString(r, 10) };
    }
    return {
      ...base,
      status: "applied",
      records: (r.get(8) ?? []).map(decodeRecordReceipt),
      result: new Uint8Array(firstBytes(r, 9)),
    };
  }

  async skipProducerStreamSeq(req) {
    const parts = [
      fieldString(1, req.producerId),
      fieldVarint(2, req.ownerEpoch),
      fieldVarint(3, req.epoch),
      fieldVarint(4, req.seq),
      fieldString(5, req.reason),
    ];
    if (req.streamEra !== undefined) parts.push(fieldVarint(6, req.streamEra));
    const resp = await this.sendRawRequest(27, concatBytes(parts));
    const r = decodeFields(firstBytes(resp, 27));
    const status = decodeStatus(firstVarint(r, 2));
    if (status === "applied") {
      return {
        operationId: firstString(r, 1),
        status: "applied",
        requestDigest: new Uint8Array(firstBytes(r, 3)),
        records: (r.get(4) ?? []).map(decodeRecordReceipt),
        result: new Uint8Array(firstBytes(r, 5)),
      };
    }
    return { operationId: firstString(r, 1), status, skipReason: firstString(r, 6) };
  }

  async advanceProducerWatermark(req) {
    const parts = [fieldString(1, req.producerId), fieldVarint(2, req.ownerEpoch), fieldVarint(3, req.epoch)];
    if (req.expectedW !== 0n) parts.push(fieldVarint(4, req.expectedW));
    if (req.newW !== 0n) parts.push(fieldVarint(5, req.newW));
    if (req.streamEra !== undefined) parts.push(fieldVarint(6, req.streamEra));
    const resp = await this.sendRawRequest(28, concatBytes(parts));
    const r = decodeFields(firstBytes(resp, 28));
    return {
      retiredThrough: firstVarint(r, 1),
      observedRetiredThrough: firstVarint(r, 2),
      advanced: firstVarint(r, 3) === 1n,
    };
  }

  async sealProducerEpoch(req) {
    const parts = [fieldString(1, req.producerId), fieldVarint(2, req.ownerEpoch), fieldVarint(3, req.epoch)];
    if (req.lastSeq !== 0n) parts.push(fieldVarint(4, req.lastSeq));
    if (req.streamEra !== undefined) parts.push(fieldVarint(5, req.streamEra));
    const resp = await this.sendRawRequest(29, concatBytes(parts));
    const r = decodeFields(firstBytes(resp, 29));
    return {
      sealedMaxEpoch: firstVarint(r, 1),
      retiredThrough: firstVarint(r, 2),
      alreadySealed: firstVarint(r, 3) === 1n,
    };
  }

  async rotateProducerStreamEra(req) {
    const parts = [fieldString(1, req.reason)];
    const resp = await this.sendRawRequest(36, concatBytes(parts));
    const r = decodeFields(firstBytes(resp, 36));
    return {
      previousStreamEra: firstVarint(r, 1),
      newStreamEra: firstVarint(r, 2),
      isolatedStreams: firstVarint(r, 3),
      rotatedAtUnixMs: firstVarint(r, 4),
    };
  }
}

async function allocateFreePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      srv.close(() => resolve(addr.port));
    });
    srv.on("error", reject);
  });
}

async function waitForPortReady(host, port, child, getStderr, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child.exitCode !== null || child.signalCode !== null) {
      throw new Error(
        `tiangz-dbproxy-server exited early (code=${child.exitCode}, signal=${child.signalCode}): ${getStderr()}`,
      );
    }
    try {
      const s = net.createConnection({ host, port });
      await new Promise((res, rej) => {
        s.once("connect", res);
        s.once("error", rej);
      });
      s.destroy();
      return;
    } catch {
      await new Promise((r) => setTimeout(r, 50));
    }
  }
  throw new Error(`tiangz-dbproxy-server did not listen on ${host}:${port} within ${timeoutMs}ms: ${getStderr()}`);
}

function findServerBinary() {
  const exe = process.platform === "win32" ? "tiangz-dbproxy-server.exe" : "tiangz-dbproxy-server";
  const candidates = [
    path.join(ROOT, "target", "debug", exe),
    path.join(ROOT, "target", "release", exe),
  ];
  return candidates.find((p) => existsSync(p));
}

test("TypeScript SDK connects over real TCP to tiangz-dbproxy-server and executes full producer watermark lifecycle", async (t) => {
  const serverBin = findServerBinary();
  if (!serverBin) {
    t.skip("tiangz-dbproxy-server binary not built yet; build via `cargo build -p tiangz-dbproxy-server --bin tiangz-dbproxy-server`");
    return;
  }

  const tcpPort = await allocateFreePort();
  const obsPort = await allocateFreePort();
  const token = "ts-sdk-real-tcp-e2e-token-0123456789";
  const tempDir = await mkdtemp(path.join(os.tmpdir(), "dbproxy-ts-e2e-"));
  const cfgPath = path.join(tempDir, "server.json");
  await writeFile(
    cfgPath,
    JSON.stringify({
      configVersion: 1,
      server: {
        listenAddr: `127.0.0.1:${tcpPort}`,
        authTokenEnv: "DBPROXY_E2E_TOKEN",
      },
      runtime: { workerThreads: 2 },
      storage: { backend: "memory", shards: 4, producerWatermarkEnabled: true },
      observability: { listenAddr: `127.0.0.1:${obsPort}` },
    }),
    "utf8",
  );

  const child = spawn(serverBin, ["--config", cfgPath], {
    cwd: ROOT,
    env: { ...process.env, DBPROXY_E2E_TOKEN: token, RUST_LOG: "warn" },
    stdio: "pipe",
  });
  let stderr = "";
  child.stderr.on("data", (d) => {
    stderr += d.toString("utf8");
  });

  try {
    await waitForPortReady("127.0.0.1", tcpPort, child, () => stderr);
    const transport = await RealTcpWireTransport.connect("127.0.0.1", tcpPort, token, [
      DBPROXY_PRODUCER_WATERMARK_CAPABILITY,
    ]);
    const client = new DbProxyClient(transport);

    try {
      // 1. Open stream
      const stream = await client.OpenProducerStream({
        producerId: "ts-e2e-prod",
        ownerEpoch: 1n,
        maxUnackedWindow: 16n,
      });
      assert.equal(stream.activeEpoch, 1n);
      assert.equal(stream.retiredThrough, 0n);

      // 2. Write seq 1 + idempotent duplicate replay + digest conflict
      const writes1 = sampleWrites();
      const res1 = await client.WriteProducerMultiTransaction({
        producerId: "ts-e2e-prod",
        ownerEpoch: 1n,
        epoch: 1n,
        seq: 1n,
        writes: writes1,
        result: new Uint8Array([0x6f, 0x6b]),
      });
      assert.equal(res1.status, "applied");
      assert.equal(res1.operationId, "tz:ps:v1:ts-e2e-prod:1:1");

      const dup1 = await client.WriteProducerMultiTransaction({
        producerId: "ts-e2e-prod",
        ownerEpoch: 1n,
        epoch: 1n,
        seq: 1n,
        writes: [writes1[1], writes1[0]],
        result: new Uint8Array([0x6f, 0x6b]),
      });
      assert.equal(dup1.status, "duplicate");

      await assert.rejects(
        client.WriteProducerMultiTransaction({
          producerId: "ts-e2e-prod",
          ownerEpoch: 1n,
          epoch: 1n,
          seq: 1n,
          writes: writes1,
          result: new Uint8Array([0x62, 0x61, 0x64]),
        }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.OperationConflict,
      );

      // 3. GetProducerStreamResult verifies exact canonical SHA-256 digest agreed between TS & Rust!
      const got1 = await client.GetProducerStreamResult({
        producerId: "ts-e2e-prod",
        epoch: 1n,
        seq: 1n,
        ownerEpoch: 1n,
      });
      assert.ok(got1 && got1.status === "applied");
      const expectedDigest = ComputeProducerMultiTransactionDigest(writes1, new Uint8Array([0x6f, 0x6b]));
      assert.equal(FormatDigestHex(got1.requestDigest), expectedDigest.hex);

      // 4. Write seq 3 (leaving gap at seq 2) -> advance to 3 rejected -> Skip(2) -> late write(2) sees skipped -> advance to 3 succeeds
      await client.WriteProducerMultiTransaction({
        producerId: "ts-e2e-prod",
        ownerEpoch: 1n,
        epoch: 1n,
        seq: 3n,
        writes: [
          {
            record: { namespace: "wallet", key: "p3" },
            schema: "account.v1",
            schemaVersion: 1,
            expectedRevision: 0n,
            payload: new Uint8Array([3]),
            updatedAtUnixMs: 2n,
          },
        ],
        result: new Uint8Array([3]),
      });
      await assert.rejects(
        client.AdvanceProducerWatermark({
          producerId: "ts-e2e-prod",
          ownerEpoch: 1n,
          epoch: 1n,
          expectedW: 0n,
          newW: 3n,
        }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.ProducerWatermarkConflict,
      );

      const skipped2 = await client.SkipProducerStreamSeq({
        producerId: "ts-e2e-prod",
        ownerEpoch: 1n,
        epoch: 1n,
        seq: 2n,
        reason: "ts-gap-skip",
      });
      assert.equal(skipped2.status, "skipped");
      const late2 = await client.WriteProducerMultiTransaction({
        producerId: "ts-e2e-prod",
        ownerEpoch: 1n,
        epoch: 1n,
        seq: 2n,
        writes: [
          {
            record: { namespace: "wallet", key: "never" },
            schema: "account.v1",
            schemaVersion: 1,
            expectedRevision: 0n,
            payload: new Uint8Array([2]),
            updatedAtUnixMs: 2n,
          },
        ],
        result: new Uint8Array([2]),
      });
      assert.equal(late2.status, "skipped");
      assert.equal(late2.skipReason, "ts-gap-skip");

      const adv3 = await client.AdvanceProducerWatermark({
        producerId: "ts-e2e-prod",
        ownerEpoch: 1n,
        epoch: 1n,
        expectedW: 0n,
        newW: 3n,
      });
      assert.equal(adv3.retiredThrough, 3n);
      assert.equal(adv3.advanced, true);

      // 5. Late retry <= W -> OPERATION_EXPIRED
      await assert.rejects(
        client.GetProducerStreamResult({ producerId: "ts-e2e-prod", epoch: 1n, seq: 1n }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.OperationExpired,
      );

      // 6. Takeover ownerEpoch=2 fences old ownerEpoch=1
      await client.OpenProducerStream({ producerId: "ts-e2e-prod", ownerEpoch: 2n });
      await assert.rejects(
        client.AdvanceProducerWatermark({
          producerId: "ts-e2e-prod",
          ownerEpoch: 1n,
          epoch: 1n,
          expectedW: 3n,
          newW: 3n,
        }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.ProducerFenced,
      );

      // 7. Seal epoch 1 -> reopen allocates epoch 2
      const sealed = await client.SealProducerEpoch({
        producerId: "ts-e2e-prod",
        ownerEpoch: 2n,
        epoch: 1n,
        lastSeq: 3n,
      });
      assert.equal(sealed.sealedMaxEpoch, 1n);
      const epoch2 = await client.OpenProducerStream({ producerId: "ts-e2e-prod", ownerEpoch: 2n });
      assert.equal(epoch2.activeEpoch, 2n);
      assert.equal(epoch2.retiredThrough, 0n);
      assert.equal(epoch2.streamEra, 1n);

      // 7b. Seal epoch 2, then verify earlier sealed epoch 1 idempotency & conflict (P2-B4)
      await client.WriteProducerMultiTransaction({
        producerId: "ts-e2e-prod",
        ownerEpoch: 2n,
        epoch: 2n,
        seq: 1n,
        writes: [
          {
            record: { namespace: "wallet", key: "e2-k1" },
            schema: "account.v1",
            schemaVersion: 1,
            expectedRevision: 0n,
            payload: new Uint8Array([9]),
            updatedAtUnixMs: 9n,
          },
        ],
        result: new Uint8Array([9]),
      });
      const sealed2 = await client.SealProducerEpoch({
        producerId: "ts-e2e-prod",
        ownerEpoch: 2n,
        epoch: 2n,
        lastSeq: 1n,
      });
      assert.equal(sealed2.sealedMaxEpoch, 2n);
      const replayEpoch1 = await client.SealProducerEpoch({
        producerId: "ts-e2e-prod",
        ownerEpoch: 2n,
        epoch: 1n,
        lastSeq: 3n,
      });
      assert.equal(replayEpoch1.alreadySealed, true);
      assert.equal(replayEpoch1.retiredThrough, 3n);
      await assert.rejects(
        client.SealProducerEpoch({
          producerId: "ts-e2e-prod",
          ownerEpoch: 2n,
          epoch: 1n,
          lastSeq: 2n,
        }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.ProducerWatermarkConflict,
      );

      // 7c. Rotate producer stream_era -> stale era=1 / omitted writers isolated until reopened under era=2 (P2-B5 + P1-1)
      const rotated = await client.RotateProducerStreamEra({ reason: "ts-rollback-recovery" });
      assert.equal(rotated.previousStreamEra, 1n);
      assert.equal(rotated.newStreamEra, 2n);
      assert.equal(rotated.isolatedStreams, 1n);
      // Same ownerEpoch with omitted streamEra -> rejected
      await assert.rejects(
        client.OpenProducerStream({ producerId: "ts-e2e-prod", ownerEpoch: 2n }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.ProducerFenced,
      );
      // Bypass (a): higher ownerEpoch with omitted streamEra -> MUST be rejected and must not mutate ownerEpoch
      await assert.rejects(
        client.OpenProducerStream({ producerId: "ts-e2e-prod", ownerEpoch: 3n }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.ProducerFenced,
      );
      // Bypass (b): brand-new post-backup stream with omitted streamEra -> MUST be rejected and not inserted
      await assert.rejects(
        client.OpenProducerStream({ producerId: "ts-new-post-backup", ownerEpoch: 1n }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.ProducerFenced,
      );
      await assert.rejects(
        client.GetProducerStreamResult({ producerId: "ts-new-post-backup", epoch: 1n, seq: 1n }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.InvalidRequest,
      );
      const createdNewPostBackup = await client.OpenProducerStream({
        producerId: "ts-new-post-backup",
        ownerEpoch: 1n,
        streamEra: 2n,
      });
      assert.equal(createdNewPostBackup.streamEra, 2n);
      // Verify ts-e2e-prod ownerEpoch stayed 2n before advancing to 3n under explicit streamEra: 2n
      const reopenedAtOldOwner = await client.OpenProducerStream({
        producerId: "ts-e2e-prod",
        ownerEpoch: 2n,
        streamEra: 2n,
      });
      assert.equal(reopenedAtOldOwner.streamEra, 2n);
      assert.equal(reopenedAtOldOwner.ownerEpoch, 2n);
      assert.equal(reopenedAtOldOwner.activeEpoch, 3n);
      const reopened = await client.OpenProducerStream({
        producerId: "ts-e2e-prod",
        ownerEpoch: 3n,
        streamEra: 2n,
      });
      assert.equal(reopened.streamEra, 2n);
      assert.equal(reopened.activeEpoch, 3n);
      await assert.rejects(
        client.WriteProducerMultiTransaction({
          producerId: "ts-e2e-prod",
          ownerEpoch: 3n,
          epoch: 3n,
          seq: 1n,
          streamEra: 1n,
          writes: [
            {
              record: { namespace: "wallet", key: "stale-era-k" },
              schema: "account.v1",
              schemaVersion: 1,
              expectedRevision: 0n,
              payload: new Uint8Array([7]),
              updatedAtUnixMs: 10n,
            },
          ],
          result: new Uint8Array([7]),
        }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.ProducerFenced,
      );
      const era2Write = await client.WriteProducerMultiTransaction({
        producerId: "ts-e2e-prod",
        ownerEpoch: 3n,
        epoch: 3n,
        seq: 1n,
        streamEra: 2n,
        writes: [
          {
            record: { namespace: "wallet", key: "era2-k1" },
            schema: "account.v1",
            schemaVersion: 1,
            expectedRevision: 0n,
            payload: new Uint8Array([8]),
            updatedAtUnixMs: 11n,
          },
        ],
        result: new Uint8Array([8]),
      });
      assert.equal(era2Write.status, "applied");

      // 8. Raw legacy ApplyMultiTransaction with reserved prefix rejected by server with InvalidRequest
      const rawLegacyBody = concatBytes([
        fieldString(1, "tz:ps:v1:ts-e2e-prod:1:1"),
        fieldBytes(2, encodeTransactionalRecordWrite(writes1[0])),
      ]);
      await assert.rejects(
        transport.sendRawRequest(15, rawLegacyBody),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.InvalidRequest,
      );
    } finally {
      transport.close();
    }
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      const exited = new Promise((resolve) => child.once("exit", resolve));
      child.kill();
      await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 2_000))]);
    }
    await rm(tempDir, { recursive: true, force: true });
    if (stderr.trim().length > 0 && child.exitCode && child.exitCode !== 0 && child.signalCode === null) {
      assert.fail(`tiangz-dbproxy-server exited abnormally: ${stderr}`);
    }
  }
});
