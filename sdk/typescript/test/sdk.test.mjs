import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import test from "node:test";

import {
  CloneDbProxyCommitEffects,
  DBPROXY_PROTOCOL_FINGERPRINT,
  DBPROXY_PROTOCOL_VERSION,
  DbProxyClient,
} from "../dist/index.js";

test("protocol lock is generated from the canonical authoritative proto", async () => {
  assert.equal(DBPROXY_PROTOCOL_VERSION, 2);
  const schema = await readFile(new URL("../../../crates/dbproxy-protocol/proto/dbproxy.proto", import.meta.url), "utf8");
  const expected = createHash("sha256")
    .update(schema.replace(/\r\n?/g, "\n"), "utf8")
    .digest("hex");
  assert.equal(DBPROXY_PROTOCOL_FINGERPRINT, expected);
});

test("snapshot writes cross the transport boundary as defensive copies", async () => {
  let captured;
  const transport = {
    load: async () => undefined,
    loadMulti: async () => [],
    save: async (write) => {
      captured = write;
      return { disposition: "applied", revision: 1n };
    },
    enqueueSnapshot: async () => undefined,
    applyTransaction: async () => ({
      disposition: "applied",
      newRevision: 1n,
      result: new Uint8Array(),
    }),
    loadTransaction: async () => undefined,
    applyMultiTransaction: async () => ({ disposition: "applied", records: [], result: new Uint8Array() }),
    loadMultiTransaction: async () => undefined,
  };
  const payload = Uint8Array.from([1, 2, 3]);
  const client = new DbProxyClient(transport);

  await client.Save({
    requestId: "save-player-1",
    record: { namespace: "player", key: "1001" },
    schema: "tiangz.player",
    schemaVersion: 1,
    payload,
    expectedRevision: 0n,
    updatedAtUnixMs: 123n,
  });
  payload[0] = 9;

  assert.deepEqual([...captured.payload], [1, 2, 3]);
  assert.equal(captured.expectedRevision, 0n);
});

test("batch load preserves order, missing records, and defensive payload ownership", async () => {
  const payload = Uint8Array.from([1, 2, 3]);
  const records = [
    { namespace: "player", key: "1001:inventory" },
    { namespace: "player", key: "1001:wallet" },
  ];
  const client = new DbProxyClient({
    load: async () => undefined,
    loadMulti: async () => [{
      record: records[0],
      schema: "player.inventory",
      schemaVersion: 1,
      revision: 2n,
      payload,
      updatedAtUnixMs: 10n,
    }, undefined],
    save: async () => ({ disposition: "applied", revision: 1n }),
    enqueueSnapshot: async () => undefined,
    applyTransaction: async () => ({ disposition: "applied", newRevision: 1n, result: new Uint8Array() }),
    loadTransaction: async () => undefined,
    applyMultiTransaction: async () => ({ disposition: "applied", records: [], result: new Uint8Array() }),
    loadMultiTransaction: async () => undefined,
  });
  const snapshots = await client.LoadMulti(records);
  payload[0] = 9;
  assert.equal(snapshots.length, 2);
  assert.deepEqual([...snapshots[0].payload], [1, 2, 3]);
  assert.equal(snapshots[1], undefined);
  assert.throws(() => client.LoadMulti([records[0], records[0]]), /duplicates/);
});

test("batch save preserves per-record outcomes and defensive writes", async () => {
  let captured;
  const payload = Uint8Array.from([1, 2, 3]);
  const client = new DbProxyClient({
    load: async () => undefined,
    loadMulti: async () => [],
    save: async () => ({ disposition: "applied", revision: 1n }),
    saveMulti: async (writes) => {
      captured = writes;
      return [
        { ok: true, result: { disposition: "applied", revision: 2n } },
        { ok: false, error: { code: 2001, message: "revision conflict", actualRevision: 3n } },
      ];
    },
    enqueueSnapshot: async () => undefined,
    enqueueMultiSnapshot: async () => [],
    applyTransaction: async () => ({ disposition: "applied", newRevision: 1n, result: new Uint8Array() }),
    loadTransaction: async () => undefined,
    applyMultiTransaction: async () => ({ disposition: "applied", records: [], result: new Uint8Array() }),
    loadMultiTransaction: async () => undefined,
  });
  const results = await client.SaveMulti([
    {
      requestId: "batch-save-1",
      record: { namespace: "player", key: "1001:wallet" },
      schema: "player.wallet",
      schemaVersion: 1,
      payload,
      expectedRevision: 1n,
      updatedAtUnixMs: 1n,
    },
    {
      requestId: "batch-save-2",
      record: { namespace: "player", key: "1001:items" },
      schema: "player.items",
      schemaVersion: 1,
      payload: new Uint8Array([4]),
      expectedRevision: 2n,
      updatedAtUnixMs: 1n,
    },
  ]);
  payload[0] = 9;
  assert.deepEqual([...captured[0].payload], [1, 2, 3]);
  assert.deepEqual(results[0], { ok: true, result: { disposition: "applied", revision: 2n } });
  assert.deepEqual(results[1], {
    ok: false,
    error: { code: 2001, message: "revision conflict", actualRevision: 3n },
  });
});

test("queued snapshots reject CAS because ACK only means backlog accepted", () => {
  const client = new DbProxyClient({
    load: async () => undefined,
    loadMulti: async () => [],
    save: async () => ({ disposition: "applied", revision: 1n }),
    enqueueSnapshot: async () => undefined,
    applyTransaction: async () => ({
      disposition: "applied",
      newRevision: 1n,
      result: new Uint8Array(),
    }),
    loadTransaction: async () => undefined,
    applyMultiTransaction: async () => ({ disposition: "applied", records: [], result: new Uint8Array() }),
    loadMultiTransaction: async () => undefined,
  });

  assert.throws(() => client.EnqueueSnapshot({
    requestId: "queued-player-1",
    record: { namespace: "player", key: "1001" },
    schema: "tiangz.player",
    schemaVersion: 1,
    payload: new Uint8Array(),
    expectedRevision: 1n,
    updatedAtUnixMs: 123n,
  }), /cannot carry expectedRevision/);
});

test("transaction receipt lookup validates identity and returns defensive bytes", async () => {
  const source = Uint8Array.from([7, 8, 9]);
  const client = new DbProxyClient({
    load: async () => undefined,
    loadMulti: async () => [],
    save: async () => ({ disposition: "applied", revision: 1n }),
    enqueueSnapshot: async () => undefined,
    applyTransaction: async () => ({
      disposition: "applied",
      newRevision: 1n,
      result: new Uint8Array(),
    }),
    loadTransaction: async (operationId, record) => ({
      operationId,
      record,
      newRevision: 3n,
      result: source,
    }),
    applyMultiTransaction: async () => ({ disposition: "applied", records: [], result: new Uint8Array() }),
    loadMultiTransaction: async () => undefined,
  });

  const receipt = await client.LoadTransaction(
    "quest-reward:player-1:5001",
    { namespace: "player", key: "player-1" },
  );
  source[0] = 99;

  assert.equal(receipt?.newRevision, 3n);
  assert.deepEqual([...(receipt?.result ?? [])], [7, 8, 9]);
});

test("multi-record transaction keeps all records and result defensive", async () => {
  let captured;
  const result = Uint8Array.from([4, 5]);
  const client = new DbProxyClient({
    load: async () => undefined,
    loadMulti: async () => [],
    save: async () => ({ disposition: "applied", revision: 1n }),
    enqueueSnapshot: async () => undefined,
    applyTransaction: async () => ({
      disposition: "applied",
      newRevision: 1n,
      result: new Uint8Array(),
    }),
    loadTransaction: async () => undefined,
    applyMultiTransaction: async (write) => {
      captured = write;
      return {
        disposition: "applied",
        records: write.writes.map((item) => ({ record: item.record, newRevision: item.expectedRevision + 1n })),
        result,
      };
    },
    loadMultiTransaction: async () => undefined,
  });
  const payload = Uint8Array.from([9]);
  const returned = await client.ApplyMultiTransaction({
    operationId: "trade-1",
    writes: [
      {
        record: { namespace: "wallet", key: "buyer" },
        schema: "wallet.snapshot",
        schemaVersion: 1,
        expectedRevision: 0n,
        payload,
        updatedAtUnixMs: 1n,
      },
      {
        record: { namespace: "wallet", key: "seller" },
        schema: "wallet.snapshot",
        schemaVersion: 1,
        expectedRevision: 2n,
        payload: new Uint8Array([8]),
        updatedAtUnixMs: 1n,
      },
    ],
    result: new Uint8Array([1]),
  });
  payload[0] = 0;
  result[0] = 0;
  assert.equal(captured.operationId, "trade-1");
  assert.equal(captured.writes.length, 2);
  assert.equal(captured.writes[0].payload[0], 9);
  assert.deepEqual([...returned.result], [4, 5]);
  assert.deepEqual([...returned.records[1].record.key], [..."seller"]);
});

test("trade transaction validates state and ledger while preserving byte ownership", async () => {
  let captured;
  const receiptResult = Uint8Array.from([5]);
  let responseVersion = 1n;
  const client = new DbProxyClient({
    applyTradeTransaction: async (transaction) => {
      captured = transaction;
      return {
        disposition: "applied",
        receipt: {
          operationId: transaction.operationId,
          tradeId: transaction.transition.tradeId,
          newTradeVersion: responseVersion,
          state: "escrowed",
          records: transaction.writes.map((write) => ({
            record: write.record,
            newRevision: 1n,
          })),
          ledgerPostingIds: transaction.ledgerPostings.map((posting) => posting.postingId),
          outboxEventIds: transaction.outboxEvents.map((event) => event.eventId),
          result: receiptResult,
        },
      };
    },
  });
  const transitionPayload = Uint8Array.from([1]);
  const snapshotPayload = Uint8Array.from([2]);
  const ledgerMetadata = Uint8Array.from([3]);
  const eventPayload = Uint8Array.from([4]);
  const resultPayload = Uint8Array.from([5]);
  const trade = {
    operationId: "trade-op-1",
    transition: {
      tradeId: "trade-1",
      expectedVersion: 0n,
      nextState: "escrowed",
      payload: transitionPayload,
      updatedAtUnixMs: 1n,
    },
    writes: [{
      record: { namespace: "inventory", key: "seller" },
      schema: "inventory.snapshot",
      schemaVersion: 1,
      expectedRevision: 0n,
      payload: snapshotPayload,
      updatedAtUnixMs: 1n,
    }],
    ledgerPostings: [
      {
        postingId: "buyer-debit",
        accountId: "buyer",
        asset: "gold",
        amount: -100n,
        metadata: ledgerMetadata,
      },
      {
        postingId: "escrow-credit",
        accountId: "escrow:trade-1",
        asset: "gold",
        amount: 100n,
        metadata: new Uint8Array(),
      },
    ],
    outboxEvents: [{
      eventId: "trade-event-1",
      topic: "trade.escrowed",
      partitionKey: "trade-1",
      payload: eventPayload,
      occurredAtUnixMs: 1n,
    }],
    result: resultPayload,
  };

  const applied = await client.ApplyTradeTransaction(trade);
  transitionPayload[0] = 9;
  snapshotPayload[0] = 9;
  ledgerMetadata[0] = 9;
  eventPayload[0] = 9;
  resultPayload[0] = 9;
  receiptResult[0] = 9;
  assert.equal(captured.transition.payload[0], 1);
  assert.equal(captured.writes[0].payload[0], 2);
  assert.equal(captured.ledgerPostings[0].metadata[0], 3);
  assert.equal(captured.outboxEvents[0].payload[0], 4);
  assert.equal(captured.result[0], 5);
  assert.deepEqual([...applied.receipt.result], [5]);

  responseVersion = 2n;
  await assert.rejects(
    () => client.ApplyTradeTransaction(trade),
    /receipt does not match the request/,
  );

  assert.throws(
    () => client.ApplyTradeTransaction({
      ...trade,
      ledgerPostings: [trade.ledgerPostings[0]],
    }),
    /ledger is not balanced/,
  );
  assert.throws(
    () => client.ApplyTradeTransaction({
      ...trade,
      transition: {
        ...trade.transition,
        expectedVersion: 1n,
        expectedState: "settled",
        nextState: "escrowed",
      },
    }),
    /illegal state transition/,
  );
});

test("SDK validation works in a bare V8 without TextEncoder", async () => {
  const original = globalThis.TextEncoder;
  globalThis.TextEncoder = undefined;
  try {
    const client = new DbProxyClient({
      load: async () => undefined,
      loadMulti: async () => [],
      save: async () => ({ disposition: "applied", revision: 1n }),
      enqueueSnapshot: async () => undefined,
      applyTransaction: async () => ({
        disposition: "applied",
        newRevision: 1n,
        result: new Uint8Array(),
      }),
      loadTransaction: async () => undefined,
      applyMultiTransaction: async () => ({ disposition: "applied", records: [], result: new Uint8Array() }),
      loadMultiTransaction: async () => undefined,
    });
    const result = await client.Save({
      requestId: "裸V8-save-1",
      record: { namespace: "玩家", key: "1001" },
      schema: "tiangz.player",
      schemaVersion: 1,
      payload: new Uint8Array(),
      expectedRevision: 0n,
      updatedAtUnixMs: 123n,
    });
    assert.equal(result.revision, 1n);
  } finally {
    globalThis.TextEncoder = original;
  }
});

test("Uint8Array and Node Buffer stay isolated across delayed sends, retries, and returned values", async () => {
  for (const [label, makeBytes] of [
    ["Uint8Array", (values) => Uint8Array.from(values)],
    ["Buffer", (values) => Buffer.from(values)],
  ]) {
    let releaseDelayed;
    const delayedGate = new Promise((resolve) => {
      releaseDelayed = resolve;
    });
    const delayedObserved = [];
    const retryObserved = [];
    const sourceSnapshotPayload = makeBytes([11, 12, 13]);
    const sourceTxResult = makeBytes([21, 22]);

    const client = new DbProxyClient({
      load: async () => ({
        record: { namespace: "player", key: "1001" },
        schema: "tiangz.player",
        schemaVersion: 1,
        revision: 3n,
        payload: sourceSnapshotPayload,
        updatedAtUnixMs: 100n,
      }),
      loadMulti: async () => [],
      save: async (write) => {
        await delayedGate;
        delayedObserved.push([...write.payload]);
        return { disposition: "applied", revision: 1n };
      },
      enqueueSnapshot: async () => undefined,
      applyTransaction: async (write) => {
        // Simulate transport-level retry of the same submitted request across async ticks.
        retryObserved.push({
          payload: [...write.payload],
          result: [...write.result],
        });
        await Promise.resolve();
        retryObserved.push({
          payload: [...write.payload],
          result: [...write.result],
        });
        return {
          disposition: "applied",
          newRevision: 2n,
          result: sourceTxResult,
        };
      },
      loadTransaction: async () => undefined,
      applyMultiTransaction: async () => ({ disposition: "applied", records: [], result: new Uint8Array() }),
      loadMultiTransaction: async () => undefined,
    });

    // 1. Delayed send: mutating caller buffer before transport reads must not alter sent bytes.
    const savePayload = makeBytes([7, 8, 9]);
    const savePromise = client.Save({
      requestId: `${label}-delayed-1`,
      record: { namespace: "player", key: "1001" },
      schema: "tiangz.player",
      schemaVersion: 1,
      payload: savePayload,
      expectedRevision: 0n,
      updatedAtUnixMs: 1n,
    });
    savePayload[0] = 99;
    releaseDelayed();
    await savePromise;
    assert.deepEqual(delayedObserved, [[7, 8, 9]], `${label} delayed send mutated`);

    // 2. Same-request retry: mutating caller buffers after submission must not alter retry attempts.
    const txPayload = makeBytes([1, 2, 3]);
    const txResult = makeBytes([4, 5]);
    const txPromise = client.ApplyTransaction({
      operationId: `${label}-retry-1`,
      record: { namespace: "player", key: "1001" },
      schema: "tiangz.player",
      schemaVersion: 1,
      expectedRevision: 1n,
      payload: txPayload,
      result: txResult,
      updatedAtUnixMs: 2n,
    });
    txPayload[0] = 88;
    txResult[0] = 77;
    const applied = await txPromise;
    assert.deepEqual(retryObserved, [
      { payload: [1, 2, 3], result: [4, 5] },
      { payload: [1, 2, 3], result: [4, 5] },
    ], `${label} retry payload/result mutated`);

    // 3. Return-value copy: mutating transport source buffers or caller returned buffers stays isolated.
    const loaded = await client.Load({ namespace: "player", key: "1001" });
    sourceSnapshotPayload[0] = 55;
    sourceTxResult[0] = 66;
    assert.deepEqual([...loaded.payload], [11, 12, 13], `${label} returned snapshot shared memory`);
    assert.deepEqual([...applied.result], [21, 22], `${label} returned tx result shared memory`);
    loaded.payload[1] = 44;
    applied.result[1] = 33;
    assert.equal(sourceSnapshotPayload[1], 12);
    assert.equal(sourceTxResult[1], 22);
  }
});

test("SDK rejects NUL text bytes and > INT64_MAX persisted timestamps/revisions before transport while allowing binary zero bytes", async () => {
  let transportCalls = 0;
  const client = new DbProxyClient({
    supportsOutboxRelay: true,
    load: async () => undefined,
    save: async () => {
      transportCalls += 1;
      return { disposition: "written", revision: 1n };
    },
    enqueueSnapshot: async () => {
      transportCalls += 1;
    },
    applyTransaction: async () => {
      transportCalls += 1;
      return { disposition: "applied", newRevision: 1n, result: new Uint8Array() };
    },
    loadTransaction: async () => undefined,
    applyMultiTransaction: async () => {
      transportCalls += 1;
      return { disposition: "applied", records: [], result: new Uint8Array() };
    },
    loadMultiTransaction: async () => undefined,
    commitRecords: async () => {
      transportCalls += 1;
      return { disposition: "applied", records: [], result: new Uint8Array() };
    },
  });

  const overflow = 1n << 63n; // INT64_MAX + 1
  const validRecord = { namespace: "player", key: "1001" };

  assert.throws(() => client.Save({
    requestId: "req\u0000bad",
    record: validRecord,
    schema: "tiangz.player",
    schemaVersion: 1,
    payload: new Uint8Array([1]),
    updatedAtUnixMs: 1n,
  }), /NUL/);
  assert.throws(() => client.Save({
    requestId: "req-1",
    record: { namespace: "player\u0000ns", key: "1001" },
    schema: "tiangz.player",
    schemaVersion: 1,
    payload: new Uint8Array([1]),
    updatedAtUnixMs: 1n,
  }), /NUL/);
  assert.throws(() => client.EnqueueSnapshot({
    requestId: "req-1",
    record: validRecord,
    schema: "tiangz\u0000player",
    schemaVersion: 1,
    payload: new Uint8Array([1]),
    updatedAtUnixMs: 1n,
  }), /NUL/);
  assert.throws(() => client.Save({
    requestId: "req-overflow-ts",
    record: validRecord,
    schema: "tiangz.player",
    schemaVersion: 1,
    payload: new Uint8Array([1]),
    updatedAtUnixMs: overflow,
  }), /int64/);
  assert.throws(() => client.Save({
    requestId: "req-overflow-rev",
    record: validRecord,
    schema: "tiangz.player",
    schemaVersion: 1,
    payload: new Uint8Array([1]),
    expectedRevision: overflow,
    updatedAtUnixMs: 1n,
  }), /int64/);
  assert.throws(() => client.ApplyTransaction({
    operationId: "op-overflow",
    record: validRecord,
    schema: "tiangz.player",
    schemaVersion: 1,
    expectedRevision: 0n,
    payload: new Uint8Array([1]),
    result: new Uint8Array(),
    updatedAtUnixMs: overflow,
  }), /int64/);
  assert.throws(() => client.CommitRecords({
    operationId: "op-append-overflow",
    writes: [{
      record: validRecord,
      schema: "tiangz.player",
      schemaVersion: 1,
      expectedRevision: 0n,
      payload: new Uint8Array([1]),
      updatedAtUnixMs: 1n,
    }],
    result: new Uint8Array(),
    appends: [{
      record: { namespace: "log", key: "1" },
      schema: "tiangz.log",
      schemaVersion: 1,
      payload: new Uint8Array([0]),
      occurredAtUnixMs: overflow,
    }],
    outboxEvents: [],
  }), /int64/);
  assert.throws(() => client.CommitRecords({
    operationId: "op-outbox-overflow",
    writes: [{
      record: validRecord,
      schema: "tiangz.player",
      schemaVersion: 1,
      expectedRevision: 0n,
      payload: new Uint8Array([1]),
      updatedAtUnixMs: 1n,
    }],
    result: new Uint8Array(),
    appends: [],
    outboxEvents: [{
      eventId: "evt-overflow",
      topic: "game.events",
      partitionKey: "p1",
      payload: new Uint8Array([1]),
      occurredAtUnixMs: overflow,
    }],
  }), /int64/);
  assert.equal(transportCalls, 0, "invalid persisted inputs must fail before transport");

  await client.EnqueueSnapshot({
    requestId: "req-binary-zeros",
    record: validRecord,
    schema: "tiangz.player",
    schemaVersion: 1,
    payload: new Uint8Array([0, 255, 0, 1]),
    updatedAtUnixMs: (1n << 63n) - 1n,
  });
  assert.equal(transportCalls, 1);
});

test("SDK validates response identity, revision progression, deterministic commit effect order, and lone UTF-16 surrogates", async () => {
  const wrongRecordClient = new DbProxyClient({
    load: async () => ({
      record: { namespace: "player", key: "wrong" },
      schema: "tiangz.player",
      schemaVersion: 1,
      revision: 1n,
      payload: new Uint8Array([1]),
      updatedAtUnixMs: 1n,
    }),
    loadMulti: async () => [],
    save: async () => ({ disposition: "applied", revision: 1n }),
    enqueueSnapshot: async () => undefined,
    applyTransaction: async () => ({
      disposition: "applied",
      newRevision: 99n,
      result: new Uint8Array(),
    }),
    loadTransaction: async () => ({
      operationId: "other-op",
      record: { namespace: "player", key: "1" },
      newRevision: 1n,
      result: new Uint8Array(),
    }),
    applyMultiTransaction: async (write) => ({
      disposition: "applied",
      records: write.writes.map((item) => ({
        record: item.record,
        newRevision: item.expectedRevision, // invalid: did not increment by 1
      })),
      result: new Uint8Array(),
    }),
    loadMultiTransaction: async () => ({
      operationId: "multi-op",
      records: [{ record: { namespace: "player", key: "wrong" }, newRevision: 1n }],
      result: new Uint8Array(),
    }),
    loadTrade: async () => ({
      tradeId: "wrong-trade",
      version: 1n,
      state: "escrowed",
      payload: new Uint8Array(),
      updatedAtUnixMs: 1n,
    }),
  });

  await assert.rejects(
    () => wrongRecordClient.Load({ namespace: "player", key: "expected" }),
    /identity/,
  );
  await assert.rejects(
    () => wrongRecordClient.ApplyTransaction({
      operationId: "tx-1",
      record: { namespace: "player", key: "1" },
      schema: "tiangz.player",
      schemaVersion: 1,
      expectedRevision: 2n,
      payload: new Uint8Array([1]),
      result: new Uint8Array(),
      updatedAtUnixMs: 1n,
    }),
    /newRevision/,
  );
  await assert.rejects(
    () => wrongRecordClient.LoadTransaction("tx-1", { namespace: "player", key: "1" }),
    /identity/,
  );
  await assert.rejects(
    () => wrongRecordClient.ApplyMultiTransaction({
      operationId: "multi-op",
      writes: [{
        record: { namespace: "player", key: "1" },
        schema: "tiangz.player",
        schemaVersion: 1,
        expectedRevision: 2n,
        payload: new Uint8Array([1]),
        updatedAtUnixMs: 1n,
      }],
      result: new Uint8Array(),
    }),
    /requested records/,
  );
  await assert.rejects(
    () => wrongRecordClient.LoadMultiTransaction("multi-op", [{ namespace: "player", key: "1" }]),
    /requested records/,
  );
  await assert.rejects(
    () => wrongRecordClient.LoadTrade("expected-trade"),
    /identity/,
  );

  // Lone UTF-16 surrogates must be rejected synchronously before transport.
  assert.throws(
    () => wrongRecordClient.Load({ namespace: "player", key: "bad\ud800key" }),
    /surrogate/i,
  );
  assert.throws(
    () => wrongRecordClient.Load({ namespace: "player", key: "bad\udc00key" }),
    /surrogate/i,
  );

  // CloneDbProxyCommitEffects must sort deterministically by Unicode code point (UTF-8 order),
  // matching Rust's Ord for str (e.g. 'B' (0x42) < 'a' (0x61), unlike localeCompare).
  const cloned = CloneDbProxyCommitEffects({
    appends: [
      { record: { namespace: "log", key: "a" }, schema: "s", schemaVersion: 1, payload: new Uint8Array(), occurredAtUnixMs: 1n },
      { record: { namespace: "log", key: "B" }, schema: "s", schemaVersion: 1, payload: new Uint8Array(), occurredAtUnixMs: 1n },
    ],
    outboxEvents: [
      { eventId: "a", topic: "t", partitionKey: "p", payload: new Uint8Array(), occurredAtUnixMs: 1n },
      { eventId: "B", topic: "t", partitionKey: "p", payload: new Uint8Array(), occurredAtUnixMs: 1n },
    ],
  });
  assert.deepEqual(cloned.appends.map((item) => item.record.key), ["B", "a"]);
  assert.deepEqual(cloned.outboxEvents.map((item) => item.eventId), ["B", "a"]);
});

test("ApplyTradeTransaction compares NFC/NFD keys and identifiers using deterministic UTF-8 order", async () => {
  const nfcKey = "\u00e9";
  const nfdKey = "e\u0301";
  const client = new DbProxyClient({
    applyTradeTransaction: async (tx) => ({
      disposition: "applied",
      receipt: {
        operationId: tx.operationId,
        tradeId: tx.transition.tradeId,
        newTradeVersion: tx.transition.expectedVersion + 1n,
        state: tx.transition.nextState,
        // Return in Rust UTF-8 order ("e\u0301" < "\u00e9"), opposite of request order.
        records: [
          { record: { namespace: "wallet", key: nfdKey }, newRevision: 2n },
          { record: { namespace: "wallet", key: nfcKey }, newRevision: 1n },
        ],
        ledgerPostingIds: [nfdKey, "B", "a", nfcKey],
        outboxEventIds: [nfdKey, "B", "a", nfcKey],
        result: tx.result,
      },
    }),
  });

  const outcome = await client.ApplyTradeTransaction({
    operationId: "trade-utf8-op",
    transition: {
      tradeId: "trade-utf8",
      expectedVersion: 0n,
      nextState: "escrowed",
      payload: new Uint8Array([1]),
      updatedAtUnixMs: 1n,
    },
    writes: [
      {
        record: { namespace: "wallet", key: nfcKey },
        schema: "wallet",
        schemaVersion: 1,
        expectedRevision: 0n,
        payload: new Uint8Array([1]),
        updatedAtUnixMs: 1n,
      },
      {
        record: { namespace: "wallet", key: nfdKey },
        schema: "wallet",
        schemaVersion: 1,
        expectedRevision: 1n,
        payload: new Uint8Array([2]),
        updatedAtUnixMs: 1n,
      },
    ],
    ledgerPostings: [
      { postingId: nfcKey, accountId: "a", asset: "gold", amount: 1n, metadata: new Uint8Array() },
      { postingId: "a", accountId: "b", asset: "gold", amount: -1n, metadata: new Uint8Array() },
      { postingId: nfdKey, accountId: "c", asset: "gold", amount: 1n, metadata: new Uint8Array() },
      { postingId: "B", accountId: "d", asset: "gold", amount: -1n, metadata: new Uint8Array() },
    ],
    outboxEvents: [
      { eventId: nfcKey, topic: "trade.v1", partitionKey: "p", payload: new Uint8Array(), occurredAtUnixMs: 1n },
      { eventId: "a", topic: "trade.v1", partitionKey: "p", payload: new Uint8Array(), occurredAtUnixMs: 1n },
      { eventId: nfdKey, topic: "trade.v1", partitionKey: "p", payload: new Uint8Array(), occurredAtUnixMs: 1n },
      { eventId: "B", topic: "trade.v1", partitionKey: "p", payload: new Uint8Array(), occurredAtUnixMs: 1n },
    ],
    result: new Uint8Array([7]),
  });
  assert.equal(outcome.disposition, "applied");
  assert.equal(outcome.receipt.records.length, 2);
});

test("Save and SaveMulti validate disposition, non-zero revision, and expectedRevision progression", async () => {
  const baseWrite = {
    requestId: "save-check-1",
    record: { namespace: "player", key: "1001" },
    schema: "tiangz.player",
    schemaVersion: 1,
    payload: new Uint8Array([1]),
    expectedRevision: 2n,
    updatedAtUnixMs: 1n,
  };

  for (const [label, badResult, pattern] of [
    ["invalid disposition", { disposition: "written", revision: 3n }, /disposition/],
    ["zero revision", { disposition: "applied", revision: 0n }, /zero revision/],
    ["mismatched expectedRevision", { disposition: "applied", revision: 4n }, /expectedRevision/],
    ["duplicate mismatched expectedRevision", { disposition: "duplicate", revision: 2n }, /expectedRevision/],
  ]) {
    const client = new DbProxyClient({
      save: async () => badResult,
      saveMulti: async () => [{ ok: true, result: badResult }],
    });
    await assert.rejects(() => client.Save(baseWrite), pattern, `Save should reject ${label}`);
    await assert.rejects(() => client.SaveMulti([baseWrite]), pattern, `SaveMulti should reject ${label}`);
  }

  // Unconditional save (no expectedRevision) rejects 0n but accepts any revision >= 1n and returns a clone.
  const unconditional = {
    requestId: "save-uncond-1",
    record: { namespace: "player", key: "1002" },
    schema: "tiangz.player",
    schemaVersion: 1,
    payload: new Uint8Array([1]),
    updatedAtUnixMs: 1n,
  };
  const zeroClient = new DbProxyClient({
    save: async () => ({ disposition: "applied", revision: 0n }),
    saveMulti: async () => [{ ok: true, result: { disposition: "applied", revision: 0n } }],
  });
  await assert.rejects(() => zeroClient.Save(unconditional), /zero revision/);
  await assert.rejects(() => zeroClient.SaveMulti([unconditional]), /zero revision/);

  const rawResult = { disposition: "duplicate", revision: 9n };
  const okClient = new DbProxyClient({
    save: async () => rawResult,
    saveMulti: async () => [{ ok: true, result: { disposition: "applied", revision: 9n } }],
  });
  const saved = await okClient.Save(unconditional);
  assert.deepEqual(saved, { disposition: "duplicate", revision: 9n });
  assert.notEqual(saved, rawResult);
  const batchSaved = await okClient.SaveMulti([unconditional]);
  assert.deepEqual(batchSaved, [{ ok: true, result: { disposition: "applied", revision: 9n } }]);
});

test("SDK validates remaining RPC branches, empty lookups, and supplementary UTF-16 surrogates", async () => {
  const validRecord = { namespace: "player", key: "1001" };
  const badClient = new DbProxyClient({
    applyTransaction: async () => ({
      disposition: "invalid",
      newRevision: 1n,
      result: new Uint8Array(),
    }),
    loadTransaction: async () => undefined,
    applyMultiTransaction: async () => ({
      disposition: "invalid",
      records: [{ record: validRecord, newRevision: 1n }],
      result: new Uint8Array(),
    }),
    loadMultiTransaction: async () => undefined,
    loadTrade: async () => undefined,
    applyTradeTransaction: async () => ({
      disposition: "invalid",
      receipt: {
        operationId: "trade-op",
        tradeId: "trade-1",
        newTradeVersion: 1n,
        state: "escrowed",
        records: [{ record: validRecord, newRevision: 1n }],
        ledgerPostingIds: [],
        outboxEventIds: [],
        result: new Uint8Array(),
      },
    }),
    loadTradeTransaction: async () => undefined,
    saveMulti: async () => [{ ok: true, result: { disposition: "bogus", revision: 1n } }],
  });

  await assert.rejects(
    () => badClient.ApplyTransaction({
      operationId: "tx-1",
      record: validRecord,
      schema: "s",
      schemaVersion: 1,
      expectedRevision: 0n,
      payload: new Uint8Array([1]),
      result: new Uint8Array(),
      updatedAtUnixMs: 1n,
    }),
    /disposition/,
  );
  assert.equal(await badClient.LoadTransaction("tx-1", validRecord), undefined);
  await assert.rejects(
    () => badClient.ApplyMultiTransaction({
      operationId: "mtx-1",
      writes: [{
        record: validRecord,
        schema: "s",
        schemaVersion: 1,
        expectedRevision: 0n,
        payload: new Uint8Array([1]),
        updatedAtUnixMs: 1n,
      }],
      result: new Uint8Array(),
    }),
    /disposition/,
  );
  assert.equal(await badClient.LoadMultiTransaction("mtx-1", [validRecord]), undefined);
  assert.equal(await badClient.LoadTrade("trade-1"), undefined);
  await assert.rejects(
    () => badClient.ApplyTradeTransaction({
      operationId: "trade-op",
      transition: {
        tradeId: "trade-1",
        expectedVersion: 0n,
        nextState: "escrowed",
        payload: new Uint8Array(),
        updatedAtUnixMs: 1n,
      },
      writes: [{
        record: validRecord,
        schema: "s",
        schemaVersion: 1,
        expectedRevision: 0n,
        payload: new Uint8Array(),
        updatedAtUnixMs: 1n,
      }],
      ledgerPostings: [],
      outboxEvents: [],
      result: new Uint8Array(),
    }),
    /disposition/,
  );
  assert.equal(await badClient.LoadTradeTransaction("trade-op", "trade-1"), undefined);
  await assert.rejects(
    () => badClient.SaveMulti([{
      requestId: "r-1",
      record: validRecord,
      schema: "s",
      schemaVersion: 1,
      payload: new Uint8Array(),
      updatedAtUnixMs: 1n,
    }]),
    /disposition/,
  );

  // Valid LoadMultiTransaction, LoadTrade, and LoadTradeTransaction lookups + identity mismatch + 4-byte emoji UTF-8 sizing.
  const emojiKey = "player-\ud83d\ude00";
  const goodClient = new DbProxyClient({
    load: async () => undefined,
    loadMultiTransaction: async () => ({
      operationId: "mtx-ok",
      records: [{ record: { namespace: "player", key: emojiKey }, newRevision: 3n }],
      result: new Uint8Array([1, 2]),
    }),
    loadTrade: async () => ({
      tradeId: "trade-ok",
      version: 2n,
      state: "escrowed",
      payload: new Uint8Array([3, 4]),
      updatedAtUnixMs: 1n,
    }),
    loadTradeTransaction: async () => ({
      operationId: "ttx-ok",
      tradeId: "trade-ok",
      newTradeVersion: 2n,
      state: "escrowed",
      records: [{ record: validRecord, newRevision: 2n }],
      ledgerPostingIds: [],
      outboxEventIds: [],
      result: new Uint8Array([5]),
    }),
  });
  const loadedMulti = await goodClient.LoadMultiTransaction("mtx-ok", [{ namespace: "player", key: emojiKey }]);
  assert.equal(loadedMulti?.records[0].record.key, emojiKey);
  assert.deepEqual([...loadedMulti.result], [1, 2]);
  const loadedTrade = await goodClient.LoadTrade("trade-ok");
  assert.equal(loadedTrade?.tradeId, "trade-ok");
  const loadedTradeTx = await goodClient.LoadTradeTransaction("ttx-ok", "trade-ok");
  assert.equal(loadedTradeTx?.operationId, "ttx-ok");
  await goodClient.Load({ namespace: "player", key: emojiKey });

  const wrongTradeTxClient = new DbProxyClient({
    loadTradeTransaction: async () => ({
      operationId: "ttx-other",
      tradeId: "trade-ok",
      newTradeVersion: 2n,
      state: "escrowed",
      records: [{ record: validRecord, newRevision: 2n }],
      ledgerPostingIds: [],
      outboxEventIds: [],
      result: new Uint8Array(),
    }),
  });
  await assert.rejects(
    () => wrongTradeTxClient.LoadTradeTransaction("ttx-ok", "trade-ok"),
    /identity/,
  );
});
