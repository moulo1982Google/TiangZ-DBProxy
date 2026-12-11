import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  DBPROXY_LEASE_FENCING_CAPABILITY,
  DBPROXY_MAX_LEASE_FENCES,
  DBPROXY_MAX_LEASE_TTL_MS,
  DBPROXY_PROTOCOL_FINGERPRINT,
  DBPROXY_PROTOCOL_VERSION,
  DbProxyClient,
  DbProxyErrorCode,
  DbProxyRemoteError,
  LeaseRecordToFenceToken,
  NormalizeLeaseFences,
} from "../dist/index.js";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..", "..");

function sampleFence(overrides = {}) {
  return {
    resourceType: "map_instance",
    resourceId: "zone-1",
    authorityEra: 1n,
    epoch: 1n,
    ownerInstance: "game-1#boot-1",
    ...overrides,
  };
}

test("NormalizeLeaseFences validates, sorts deterministically, deduplicates, and works without TextEncoder", () => {
  const originalTextEncoder = globalThis.TextEncoder;
  try {
    globalThis.TextEncoder = undefined;
    const b = sampleFence({ resourceId: "zone-b", epoch: 2n });
    const a = sampleFence({ resourceId: "zone-a", epoch: 1n });
    const normalized = NormalizeLeaseFences([b, a, b]);
    assert.deepEqual(normalized, [a, b]);

    // Conflicting tokens for the same resource must fail
    assert.throws(
      () => NormalizeLeaseFences([a, { ...a, epoch: 9n }]),
      /conflicting tokens/,
    );

    // Exceeding MAX_LEASE_FENCES fails
    const tooMany = Array.from({ length: DBPROXY_MAX_LEASE_FENCES + 1 }, (_, i) =>
      sampleFence({ resourceId: `r-${i}` }),
    );
    assert.throws(() => NormalizeLeaseFences(tooMany), RangeError);

    // Reject NUL, empty, lone UTF-16 surrogates, zero/overflow authorityEra/epoch
    assert.throws(() => NormalizeLeaseFences([sampleFence({ resourceType: "" })]), TypeError);
    assert.throws(() => NormalizeLeaseFences([sampleFence({ resourceId: "bad\u0000id" })]), TypeError);
    assert.throws(() => NormalizeLeaseFences([sampleFence({ ownerInstance: "\ud800" })]), TypeError);
    assert.throws(() => NormalizeLeaseFences([sampleFence({ authorityEra: 0n })]), RangeError);
    assert.throws(() => NormalizeLeaseFences([sampleFence({ epoch: 0n })]), RangeError);
    assert.throws(
      () => NormalizeLeaseFences([sampleFence({ epoch: 0x8000_0000_0000_0000n })]),
      RangeError,
    );
  } finally {
    globalThis.TextEncoder = originalTextEncoder;
  }
});

test("SDK enforces lease_fencing_v1 capability fail-closed, rejects queued fences, and validates response identities", async () => {
  const unsupportedTransport = {
    supportsLeaseFencing: false,
    supportsProducerWatermark: true,
    async load() { return undefined; },
    async loadMulti() { return []; },
    async save() { return { disposition: "applied", revision: 1n }; },
    async saveMulti() { return [{ ok: true, result: { disposition: "applied", revision: 1n } }]; },
    async enqueueSnapshot() {},
    async enqueueMultiSnapshot() { return [{ ok: true }]; },
    async applyTransaction() { return { disposition: "applied", newRevision: 1n, result: new Uint8Array() }; },
    async loadTransaction() { return undefined; },
    async applyMultiTransaction() { return { disposition: "applied", records: [], result: new Uint8Array() }; },
    async loadMultiTransaction() { return undefined; },
    async commitRecords() { return { disposition: "applied", records: [], result: new Uint8Array() }; },
    async writeProducerMultiTransaction() {
      return { operationId: "tz:ps:v1:p:1:1", status: "applied", records: [], result: new Uint8Array() };
    },
  };
  const unsupportedClient = new DbProxyClient(unsupportedTransport);
  const fence = sampleFence();

  // All 6 lease RPCs fail closed with UnsupportedCapability
  assert.throws(
    () =>
      unsupportedClient.AcquireLease({
        resourceType: "map_instance",
        resourceId: "zone-1",
        ownerInstance: "game-1",
        ttlMs: 10_000n,
        pendingTtlMs: 2_000n,
        requestId: "req-1",
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );
  assert.throws(
    () =>
      unsupportedClient.GetLease({
        resourceType: "map_instance",
        resourceId: "zone-1",
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );
  assert.throws(
    () => unsupportedClient.RotateLeaseAuthorityEra({ reason: "restore" }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );

  // All 6 write RPCs carrying non-empty leaseFences fail closed on unsupported transport
  assert.throws(
    () =>
      unsupportedClient.Save({
        requestId: "s-1",
        record: { namespace: "map", key: "k1" },
        schema: "s.v1",
        schemaVersion: 1,
        payload: new Uint8Array([1]),
        expectedRevision: 0n,
        updatedAtUnixMs: 1n,
        leaseFences: [fence],
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );
  assert.throws(
    () =>
      unsupportedClient.SaveMulti(
        [
          {
            requestId: "s-1",
            record: { namespace: "map", key: "k1" },
            schema: "s.v1",
            schemaVersion: 1,
            payload: new Uint8Array([1]),
            expectedRevision: 0n,
            updatedAtUnixMs: 1n,
          },
        ],
        [fence],
      ),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );
  assert.throws(
    () =>
      unsupportedClient.ApplyTransaction({
        operationId: "tx-1",
        record: { namespace: "map", key: "k1" },
        schema: "s.v1",
        schemaVersion: 1,
        expectedRevision: 0n,
        payload: new Uint8Array([1]),
        result: new Uint8Array(),
        updatedAtUnixMs: 1n,
        leaseFences: [fence],
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );
  assert.throws(
    () =>
      unsupportedClient.ApplyMultiTransaction({
        operationId: "mtx-1",
        writes: [
          {
            record: { namespace: "map", key: "k1" },
            schema: "s.v1",
            schemaVersion: 1,
            expectedRevision: 0n,
            payload: new Uint8Array([1]),
            updatedAtUnixMs: 1n,
          },
        ],
        result: new Uint8Array(),
        leaseFences: [fence],
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );
  assert.throws(
    () =>
      unsupportedClient.CommitRecords({
        operationId: "commit-1",
        writes: [
          {
            record: { namespace: "map", key: "k1" },
            schema: "s.v1",
            schemaVersion: 1,
            expectedRevision: 0n,
            payload: new Uint8Array([1]),
            updatedAtUnixMs: 1n,
          },
        ],
        appends: [],
        outboxEvents: [],
        result: new Uint8Array(),
        leaseFences: [fence],
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );
  assert.throws(
    () =>
      unsupportedClient.WriteProducerMultiTransaction({
        producerId: "p-1",
        ownerEpoch: 1n,
        epoch: 1n,
        seq: 1n,
        writes: [
          {
            record: { namespace: "map", key: "k1" },
            schema: "s.v1",
            schemaVersion: 1,
            expectedRevision: 0n,
            payload: new Uint8Array([1]),
            updatedAtUnixMs: 1n,
          },
        ],
        result: new Uint8Array(),
        leaseFences: [fence],
      }),
    (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
  );

  // Queued snapshots ALWAYS reject leaseFences
  assert.throws(
    () =>
      unsupportedClient.EnqueueSnapshot({
        requestId: "q-1",
        record: { namespace: "map", key: "k1" },
        schema: "s.v1",
        schemaVersion: 1,
        payload: new Uint8Array([1]),
        updatedAtUnixMs: 1n,
        leaseFences: [fence],
      }),
    /queued snapshots cannot carry leaseFences/,
  );
  assert.throws(
    () =>
      unsupportedClient.EnqueueMultiSnapshot([
        {
          requestId: "q-1",
          record: { namespace: "map", key: "k1" },
          schema: "s.v1",
          schemaVersion: 1,
          payload: new Uint8Array([1]),
          updatedAtUnixMs: 1n,
          leaseFences: [fence],
        },
      ]),
    /queued snapshots cannot carry leaseFences/,
  );

  // Tampered response identity and out-of-range TTL are rejected
  const badReplyClient = new DbProxyClient({
    ...unsupportedTransport,
    supportsLeaseFencing: true,
    async acquireLease() {
      return {
        lease: {
          tenantId: "default",
          resourceType: "map_instance",
          resourceId: "WRONG-RESOURCE",
          authorityEra: 1n,
          epoch: 1n,
          ownerInstance: "game-1",
          state: "pending",
          expiresAtUnixMs: 20_000n,
          revision: 1n,
          authorityNowUnixMs: 10_000n,
        },
        idempotentReplay: false,
      };
    },
    async rotateLeaseAuthorityEra() {
      return {
        previousAuthorityEra: 2n,
        newAuthorityEra: 2n,
        invalidatedLeases: 0n,
        rotatedAtUnixMs: 10_000n,
      };
    },
  });
  assert.throws(
    () =>
      badReplyClient.AcquireLease({
        resourceType: "map_instance",
        resourceId: "zone-1",
        ownerInstance: "game-1",
        ttlMs: DBPROXY_MAX_LEASE_TTL_MS + 1n,
        pendingTtlMs: 1_000n,
        requestId: "r-ttl",
      }),
    RangeError,
  );
  await assert.rejects(
    badReplyClient.AcquireLease({
      resourceType: "map_instance",
      resourceId: "zone-1",
      ownerInstance: "game-1",
      ttlMs: 10_000n,
      pendingTtlMs: 1_000n,
      requestId: "r-bad-id",
    }),
    /identity does not match/,
  );
  await assert.rejects(
    badReplyClient.RotateLeaseAuthorityEra({ reason: "bad-era" }),
    /did not advance authorityEra/,
  );
});

// Minimal protobuf wire helpers for real-TCP E2E verification against compiled Rust binaries
function encodeVarint(value) {
  let v = typeof value === "bigint" ? value : BigInt(value);
  const out = [];
  while (v >= 0x80n) {
    out.push(Number((v & 0x7fn) | 0x80n));
    v >>= 7n;
  }
  out.push(Number(v));
  return Buffer.from(out);
}
function fieldVarint(fieldNum, value) {
  return Buffer.concat([encodeVarint((fieldNum << 3) | 0), encodeVarint(value)]);
}
function fieldBytes(fieldNum, buf) {
  const b = Buffer.isBuffer(buf) ? buf : Buffer.from(buf);
  return Buffer.concat([encodeVarint((fieldNum << 3) | 2), encodeVarint(b.length), b]);
}
function fieldString(fieldNum, str) {
  return fieldBytes(fieldNum, Buffer.from(str, "utf8"));
}
function decodeFields(buf) {
  const fields = new Map();
  let offset = 0;
  while (offset < buf.length) {
    let tag = 0n;
    let shift = 0n;
    while (true) {
      const byte = buf[offset++];
      tag |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) break;
      shift += 7n;
    }
    const fieldNum = Number(tag >> 3n);
    const wireType = Number(tag & 7n);
    let value;
    if (wireType === 0) {
      let v = 0n;
      let s = 0n;
      while (true) {
        const byte = buf[offset++];
        v |= BigInt(byte & 0x7f) << s;
        if ((byte & 0x80) === 0) break;
        s += 7n;
      }
      value = v;
    } else if (wireType === 2) {
      let len = 0n;
      let s = 0n;
      while (true) {
        const byte = buf[offset++];
        len |= BigInt(byte & 0x7f) << s;
        if ((byte & 0x80) === 0) break;
        s += 7n;
      }
      const n = Number(len);
      value = buf.subarray(offset, offset + n);
      offset += n;
    } else {
      throw new Error(`unsupported wire type ${wireType}`);
    }
    if (!fields.has(fieldNum)) fields.set(fieldNum, []);
    fields.get(fieldNum).push(value);
  }
  return fields;
}
function firstBuf(map, num) {
  const list = map.get(num);
  return list && list.length > 0 ? list[0] : undefined;
}
function firstVarint(map, num, fallback = 0n) {
  const list = map.get(num);
  return list && list.length > 0 ? list[0] : fallback;
}
function firstStr(map, num, fallback = "") {
  const b = firstBuf(map, num);
  return b ? b.toString("utf8") : fallback;
}

function encodeFenceToken(token) {
  return Buffer.concat([
    fieldString(1, token.resourceType),
    fieldString(2, token.resourceId),
    fieldVarint(3, token.authorityEra),
    fieldVarint(4, token.epoch),
    fieldString(5, token.ownerInstance),
  ]);
}
function decodeLeaseState(val) {
  if (val === 1n) return "pending";
  if (val === 2n) return "active";
  if (val === 3n) return "released";
  throw new Error(`invalid lease state ${val}`);
}
function decodeLeaseRecord(buf) {
  const f = decodeFields(buf);
  return {
    tenantId: firstStr(f, 1),
    resourceType: firstStr(f, 2),
    resourceId: firstStr(f, 3),
    authorityEra: firstVarint(f, 4),
    epoch: firstVarint(f, 5),
    ownerInstance: firstStr(f, 6),
    state: decodeLeaseState(firstVarint(f, 7)),
    expiresAtUnixMs: firstVarint(f, 8),
    revision: firstVarint(f, 9),
    authorityNowUnixMs: firstVarint(f, 10),
  };
}

class LeaseTcpTransport {
  constructor(socket, serverCapabilities) {
    this.socket = socket;
    this.rpcId = 1n;
    this.supportsLeaseFencing = serverCapabilities.includes(DBPROXY_LEASE_FENCING_CAPABILITY);
    this.buffer = Buffer.alloc(0);
    this.waiters = [];
    this.closedError = null;
    socket.on("data", (chunk) => {
      this.buffer = Buffer.concat([this.buffer, chunk]);
      this.drain();
    });
    socket.on("error", (err) => this.failAll(err));
    socket.on("close", () => this.failAll(new Error("lease TCP connection closed")));
  }
  failAll(err) {
    if (!this.closedError) {
      this.closedError = err;
    }
    while (this.waiters.length > 0) {
      this.waiters.shift().reject(this.closedError);
    }
  }
  drain() {
    while (this.buffer.length >= 4 && this.waiters.length > 0) {
      const len = this.buffer.readUInt32BE(0);
      if (this.buffer.length < 4 + len) break;
      const frame = this.buffer.subarray(4, 4 + len);
      this.buffer = this.buffer.subarray(4 + len);
      this.waiters.shift().resolve(frame);
    }
  }
  nextFrame() {
    if (this.buffer.length >= 4) {
      const len = this.buffer.readUInt32BE(0);
      if (this.buffer.length >= 4 + len) {
        const frame = this.buffer.subarray(4, 4 + len);
        this.buffer = this.buffer.subarray(4 + len);
        return Promise.resolve(frame);
      }
    }
    if (this.closedError) {
      return Promise.reject(this.closedError);
    }
    return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
  }
  async sendRaw(payload) {
    const hdr = Buffer.alloc(4);
    hdr.writeUInt32BE(payload.length, 0);
    this.socket.write(Buffer.concat([hdr, payload]));
    return this.nextFrame();
  }
  static async connect(host, port, token, requiredCapabilities) {
    const socket = net.createConnection({ host, port });
    await new Promise((res, rej) => {
      socket.once("connect", res);
      socket.once("error", rej);
    });
    const t = new LeaseTcpTransport(socket, []);
    const helloBody = Buffer.concat([
      fieldVarint(1, DBPROXY_PROTOCOL_VERSION),
      fieldString(2, DBPROXY_PROTOCOL_FINGERPRINT),
      fieldString(3, token),
      fieldString(4, "ts-lease-e2e"),
      fieldString(5, DBPROXY_LEASE_FENCING_CAPABILITY),
      ...requiredCapabilities.map((c) => fieldString(6, c)),
    ]);
    const frame = await t.sendRaw(fieldBytes(1, helloBody));
    const sf = decodeFields(frame);
    const sh = decodeFields(firstBuf(sf, 1));
    if (firstVarint(sh, 3) !== 1n) {
      const err = decodeFields(firstBuf(sh, 4));
      throw new DbProxyRemoteError(Number(firstVarint(err, 1)), firstStr(err, 2));
    }
    const caps = (sh.get(6) ?? []).map((b) => b.toString("utf8"));
    t.supportsLeaseFencing = caps.includes(DBPROXY_LEASE_FENCING_CAPABILITY);
    return t;
  }
  async rpc(bodyFieldNum, bodyBuf) {
    const id = this.rpcId++;
    const reqEnv = Buffer.concat([fieldVarint(1, id), fieldBytes(bodyFieldNum, bodyBuf)]);
    const frame = await this.sendRaw(fieldBytes(2, reqEnv));
    const sf = decodeFields(frame);
    const resp = decodeFields(firstBuf(sf, 2));
    const errBuf = firstBuf(resp, 2);
    if (errBuf) {
      const e = decodeFields(errBuf);
      throw new DbProxyRemoteError(Number(firstVarint(e, 1)), firstStr(e, 2));
    }
    return resp;
  }
  async acquireLease(req) {
    const body = Buffer.concat([
      fieldString(1, req.resourceType),
      fieldString(2, req.resourceId),
      fieldString(3, req.ownerInstance),
      fieldVarint(4, req.ttlMs),
      fieldVarint(5, req.pendingTtlMs),
      fieldString(6, req.requestId),
    ]);
    const resp = await this.rpc(30, body);
    const r = decodeFields(firstBuf(resp, 30));
    return { lease: decodeLeaseRecord(firstBuf(r, 1)), idempotentReplay: firstVarint(r, 2) === 1n };
  }
  async activateLease(req) {
    const body = Buffer.concat([
      fieldString(1, req.resourceType),
      fieldString(2, req.resourceId),
      fieldVarint(3, req.authorityEra),
      fieldVarint(4, req.epoch),
      fieldString(5, req.ownerInstance),
      fieldString(6, req.requestId),
    ]);
    const resp = await this.rpc(31, body);
    const r = decodeFields(firstBuf(resp, 31));
    return { lease: decodeLeaseRecord(firstBuf(r, 1)), idempotentReplay: firstVarint(r, 2) === 1n };
  }
  async renewLease(req) {
    const body = Buffer.concat([
      fieldString(1, req.resourceType),
      fieldString(2, req.resourceId),
      fieldVarint(3, req.authorityEra),
      fieldVarint(4, req.epoch),
      fieldString(5, req.ownerInstance),
      fieldVarint(6, req.ttlMs),
      fieldString(7, req.requestId),
    ]);
    const resp = await this.rpc(32, body);
    const r = decodeFields(firstBuf(resp, 32));
    return { lease: decodeLeaseRecord(firstBuf(r, 1)), idempotentReplay: firstVarint(r, 2) === 1n };
  }
  async releaseLease(req) {
    const body = Buffer.concat([
      fieldString(1, req.resourceType),
      fieldString(2, req.resourceId),
      fieldVarint(3, req.authorityEra),
      fieldVarint(4, req.epoch),
      fieldString(5, req.ownerInstance),
      fieldString(6, req.requestId),
    ]);
    const resp = await this.rpc(33, body);
    const r = decodeFields(firstBuf(resp, 33));
    return { lease: decodeLeaseRecord(firstBuf(r, 1)), idempotentReplay: firstVarint(r, 2) === 1n };
  }
  async getLease(req) {
    const body = Buffer.concat([fieldString(1, req.resourceType), fieldString(2, req.resourceId)]);
    const resp = await this.rpc(34, body);
    const r = decodeFields(firstBuf(resp, 34));
    const leaseBuf = firstBuf(r, 1);
    return {
      lease: leaseBuf ? decodeLeaseRecord(leaseBuf) : undefined,
      authorityEra: firstVarint(r, 2),
      authorityWritable: firstVarint(r, 3) === 1n,
      authorityNowUnixMs: firstVarint(r, 4),
    };
  }
  async rotateLeaseAuthorityEra(req) {
    const body = fieldString(1, req.reason);
    const resp = await this.rpc(35, body);
    const r = decodeFields(firstBuf(resp, 35));
    return {
      previousAuthorityEra: firstVarint(r, 1),
      newAuthorityEra: firstVarint(r, 2),
      invalidatedLeases: firstVarint(r, 3),
      rotatedAtUnixMs: firstVarint(r, 4),
    };
  }
  async save(write) {
    const parts = [
      fieldString(1, write.requestId),
      fieldBytes(2, Buffer.concat([fieldString(1, write.record.namespace), fieldString(2, write.record.key)])),
      fieldString(3, write.schema),
      fieldVarint(4, write.schemaVersion),
      fieldBytes(5, write.payload),
      fieldVarint(7, write.updatedAtUnixMs),
    ];
    if (write.expectedRevision !== undefined) {
      parts.push(fieldVarint(6, write.expectedRevision));
    }
    if (write.leaseFences) {
      for (const token of write.leaseFences) {
        parts.push(fieldBytes(8, encodeFenceToken(token)));
      }
    }
    const resp = await this.rpc(11, Buffer.concat(parts));
    const r = decodeFields(firstBuf(resp, 11));
    return {
      disposition: firstVarint(r, 1) === 1n ? "applied" : "duplicate",
      revision: firstVarint(r, 2),
    };
  }
  async load() { return undefined; }
  async loadMulti() { return []; }
  async saveMulti() { return []; }
  async enqueueSnapshot() {}
  async enqueueMultiSnapshot() { return []; }
  async applyTransaction() { return { disposition: "applied", newRevision: 1n, result: new Uint8Array() }; }
  async loadTransaction() { return undefined; }
  async applyMultiTransaction(write) {
    const parts = [fieldString(1, write.operationId)];
    for (const item of write.writes) {
      const itemParts = [
        fieldBytes(1, Buffer.concat([fieldString(1, item.record.namespace), fieldString(2, item.record.key)])),
        fieldString(2, item.schema),
        fieldVarint(3, item.schemaVersion),
        fieldVarint(4, item.expectedRevision),
        fieldBytes(5, item.payload),
        fieldVarint(6, item.updatedAtUnixMs),
      ];
      parts.push(fieldBytes(2, Buffer.concat(itemParts)));
    }
    parts.push(fieldBytes(3, write.result));
    if (write.leaseFences) {
      for (const token of write.leaseFences) {
        parts.push(fieldBytes(4, encodeFenceToken(token)));
      }
    }
    const resp = await this.rpc(15, Buffer.concat(parts));
    const r = decodeFields(firstBuf(resp, 15));
    const records = (r.get(2) ?? []).map((buf) => {
      const rf = decodeFields(buf);
      const rk = decodeFields(firstBuf(rf, 1));
      return {
        record: { namespace: firstStr(rk, 1), key: firstStr(rk, 2) },
        newRevision: firstVarint(rf, 2),
      };
    });
    return {
      disposition: firstVarint(r, 1) === 1n ? "applied" : "duplicate",
      records,
      result: new Uint8Array(firstBuf(r, 3) ?? []),
    };
  }
  async loadMultiTransaction() { return undefined; }
  close() { this.socket.destroy(); }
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
      throw new Error(`process exited early (code=${child.exitCode}): ${getStderr()}`);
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
  throw new Error(`port ${host}:${port} not ready: ${getStderr()}`);
}

function findBinary(baseName) {
  const exe = process.platform === "win32" ? `${baseName}.exe` : baseName;
  const candidates = [
    path.join(ROOT, "target", "debug", exe),
    path.join(ROOT, "target", "release", exe),
  ];
  return candidates.find((p) => existsSync(p));
}

test("TypeScript SDK connects over real TCP to tiangz-dbproxy-server and tiangz-lease-authority for full lease & fencing lifecycle", async (t) => {
  const serverBin = findBinary("tiangz-dbproxy-server");
  const leaseBin = findBinary("tiangz-lease-authority");
  if (!serverBin || !leaseBin) {
    t.skip("server binaries not built yet; build via `cargo build -p tiangz-dbproxy-server --bin tiangz-dbproxy-server --bin tiangz-lease-authority`");
    return;
  }

  const token = "ts-lease-e2e-token-0123456789abcdef";
  const tcpPort = await allocateFreePort();
  const obsPort = await allocateFreePort();
  const leasePort = await allocateFreePort();
  const tempDir = await mkdtemp(path.join(os.tmpdir(), "dbproxy-ts-lease-"));
  const cfgPath = path.join(tempDir, "server.json");
  await writeFile(
    cfgPath,
    JSON.stringify({
      configVersion: 1,
      server: { listenAddr: `127.0.0.1:${tcpPort}`, authTokenEnv: "DBPROXY_LEASE_E2E_TOKEN" },
      runtime: { workerThreads: 2 },
      storage: { backend: "memory", shards: 2, leaseFencingEnabled: true, producerWatermarkEnabled: true },
      observability: { listenAddr: `127.0.0.1:${obsPort}` },
    }),
    "utf8",
  );

  const serverChild = spawn(serverBin, ["--config", cfgPath], {
    cwd: ROOT,
    env: { ...process.env, DBPROXY_LEASE_E2E_TOKEN: token, RUST_LOG: "warn" },
    stdio: "pipe",
  });
  let serverStderr = "";
  serverChild.stderr.on("data", (d) => { serverStderr += d.toString("utf8"); });

  const leaseChild = spawn(
    leaseBin,
    ["--listen", `127.0.0.1:${leasePort}`, "--memory", "--auth-token-env", "DBPROXY_LEASE_E2E_TOKEN"],
    {
      cwd: ROOT,
      env: { ...process.env, DBPROXY_LEASE_E2E_TOKEN: token, RUST_LOG: "warn" },
      stdio: "pipe",
    },
  );
  let leaseStderr = "";
  leaseChild.stderr.on("data", (d) => { leaseStderr += d.toString("utf8"); });

  try {
    await waitForPortReady("127.0.0.1", tcpPort, serverChild, () => serverStderr);
    await waitForPortReady("127.0.0.1", leasePort, leaseChild, () => leaseStderr);

    // 1. Full DBProxy server: acquire -> activate -> fenced save -> era rotation -> old era LeaseFenced
    const fullTransport = await LeaseTcpTransport.connect("127.0.0.1", tcpPort, token, [
      DBPROXY_LEASE_FENCING_CAPABILITY,
    ]);
    const fullClient = new DbProxyClient(fullTransport);
    try {
      const acq = await fullClient.AcquireLease({
        resourceType: "map_instance",
        resourceId: "ts-map-1",
        ownerInstance: "ts-node-1",
        ttlMs: 15_000n,
        pendingTtlMs: 3_000n,
        requestId: "ts-acq-1",
      });
      assert.equal(acq.lease.epoch, 1n);
      assert.equal(acq.lease.state, "pending");
      const act = await fullClient.ActivateLease({
        resourceType: "map_instance",
        resourceId: "ts-map-1",
        authorityEra: acq.lease.authorityEra,
        epoch: acq.lease.epoch,
        ownerInstance: "ts-node-1",
        requestId: "ts-act-1",
      });
      assert.equal(act.lease.state, "active");
      const token1 = LeaseRecordToFenceToken(act.lease);

      const saved = await fullClient.Save({
        requestId: "ts-save-1",
        record: { namespace: "map", key: "ts-map-1" },
        schema: "map.v1",
        schemaVersion: 1,
        payload: new Uint8Array([1, 2, 3]),
        expectedRevision: 0n,
        updatedAtUnixMs: 1000n,
        leaseFences: [token1],
      });
      assert.equal(saved.disposition, "applied");
      assert.equal(saved.revision, 1n);

      const multiSaved = await fullClient.ApplyMultiTransaction({
        operationId: "ts-mtx-1",
        writes: [
          {
            record: { namespace: "map", key: "ts-multi-a" },
            schema: "map.v1",
            schemaVersion: 1,
            expectedRevision: 0n,
            payload: new Uint8Array([4, 5]),
            updatedAtUnixMs: 1001n,
          },
          {
            record: { namespace: "map", key: "ts-multi-b" },
            schema: "map.v1",
            schemaVersion: 1,
            expectedRevision: 0n,
            payload: new Uint8Array([6, 7]),
            updatedAtUnixMs: 1001n,
          },
        ],
        result: new Uint8Array([0x6f, 0x6b]),
        leaseFences: [token1],
      });
      assert.equal(multiSaved.disposition, "applied");
      assert.equal(multiSaved.records.length, 2);

      const rotated = await fullClient.RotateLeaseAuthorityEra({ reason: "ts-restore-check" });
      assert.equal(rotated.previousAuthorityEra, 1n);
      assert.equal(rotated.newAuthorityEra, 2n);
      assert.equal(rotated.invalidatedLeases, 1n);

      await assert.rejects(
        fullClient.Save({
          requestId: "ts-save-stale",
          record: { namespace: "map", key: "ts-map-1" },
          schema: "map.v1",
          schemaVersion: 1,
          payload: new Uint8Array([9]),
          expectedRevision: 1n,
          updatedAtUnixMs: 2000n,
          leaseFences: [token1],
        }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.LeaseFenced,
      );
      await assert.rejects(
        fullClient.ApplyMultiTransaction({
          operationId: "ts-mtx-stale",
          writes: [
            {
              record: { namespace: "map", key: "ts-multi-a" },
              schema: "map.v1",
              schemaVersion: 1,
              expectedRevision: 1n,
              payload: new Uint8Array([9]),
              updatedAtUnixMs: 2001n,
            },
          ],
          result: new Uint8Array([0x6e, 0x6f]),
          leaseFences: [token1],
        }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.LeaseFenced,
      );
    } finally {
      fullTransport.close();
    }

    // 2. Standalone tiangz-lease-authority binary: serves lease RPCs and rejects Save with UnsupportedCapability
    const authTransport = await LeaseTcpTransport.connect("127.0.0.1", leasePort, token, [
      DBPROXY_LEASE_FENCING_CAPABILITY,
    ]);
    const authClient = new DbProxyClient(authTransport);
    try {
      const gotEmpty = await authClient.GetLease({
        resourceType: "map_instance",
        resourceId: "standalone-1",
      });
      assert.equal(gotEmpty.lease, undefined);
      assert.equal(gotEmpty.authorityWritable, true);
      assert.equal(gotEmpty.authorityEra, 1n);

      const acq = await authClient.AcquireLease({
        resourceType: "map_instance",
        resourceId: "standalone-1",
        ownerInstance: "ts-standalone-owner",
        ttlMs: 10_000n,
        pendingTtlMs: 3_000n,
        requestId: "standalone-acq-1",
      });
      assert.equal(acq.lease.epoch, 1n);
      await authClient.ActivateLease({
        resourceType: "map_instance",
        resourceId: "standalone-1",
        authorityEra: 1n,
        epoch: 1n,
        ownerInstance: "ts-standalone-owner",
        requestId: "standalone-act-1",
      });
      const ren = await authClient.RenewLease({
        resourceType: "map_instance",
        resourceId: "standalone-1",
        authorityEra: 1n,
        epoch: 1n,
        ownerInstance: "ts-standalone-owner",
        ttlMs: 15_000n,
        requestId: "standalone-ren-1",
      });
      assert.equal(ren.lease.state, "active");
      const rel = await authClient.ReleaseLease({
        resourceType: "map_instance",
        resourceId: "standalone-1",
        authorityEra: 1n,
        epoch: 1n,
        ownerInstance: "ts-standalone-owner",
        requestId: "standalone-rel-1",
      });
      assert.equal(rel.lease.state, "released");
      assert.equal(rel.lease.epoch, 1n);

      await assert.rejects(
        authClient.Save({
          requestId: "standalone-data-save",
          record: { namespace: "map", key: "nope" },
          schema: "map.v1",
          schemaVersion: 1,
          payload: new Uint8Array([1]),
          expectedRevision: 0n,
          updatedAtUnixMs: 1000n,
        }),
        (err) => err instanceof DbProxyRemoteError && err.code === DbProxyErrorCode.UnsupportedCapability,
      );
    } finally {
      authTransport.close();
    }
  } finally {
    const stopChild = async (child) => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const exited = new Promise((resolve) => child.once("exit", resolve));
      child.kill();
      await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 2000))]);
    };
    await Promise.all([stopChild(serverChild), stopChild(leaseChild)]);
    await rm(tempDir, { recursive: true, force: true });
  }
});
