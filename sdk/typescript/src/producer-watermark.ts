/**
 * 生产者幂等回执水位线的运行时无关 TypeScript 契约、保留命名空间映射与规范化 SHA-256 摘要。
 * 不依赖 `node:crypto` 或 `TextEncoder`，在裸 V8、Node 和浏览器中与 Rust `dbproxy-core` 逐字节一致。
 *
 * Runtime-neutral TypeScript contract, reserved operation namespace helpers, and canonical
 * SHA-256 request digest for producer watermark streams. Zero `node:*` or `TextEncoder` imports;
 * produces byte-for-byte identical digests to Rust `dbproxy-core`.
 */

import type {
  DbProxyMultiTransactionRecordReceipt,
  DbProxyTransactionalRecordWrite,
} from "./index.js";
import type { DbProxyLeaseFenceToken } from "./lease-authority.js";

export const DBPROXY_PRODUCER_WATERMARK_CAPABILITY = "producer_watermark_v1";
export const DBPROXY_PRODUCER_OPERATION_ID_PREFIX = "tz:ps:v1:";
export const DBPROXY_MAX_PRODUCER_ID_BYTES = 128;
export const DBPROXY_MAX_PRODUCER_SKIP_REASON_BYTES = 256;
export const DBPROXY_MAX_PRODUCER_ERA_ROTATION_REASON_BYTES = 256;
export const DBPROXY_DEFAULT_MAX_UNACKED_WINDOW = 1_024n;
export const DBPROXY_MAX_CONFIGURED_UNACKED_WINDOW = 65_536n;
export const DBPROXY_PRODUCER_MULTI_TRANSACTION_OP_KIND = "apply_multi_transaction";
export const DBPROXY_PRODUCER_SKIP_OP_KIND = "skip";
export const DBPROXY_PRODUCER_DIGEST_BYTES = 32;

const INT64_MAX = 0x7fff_ffff_ffff_ffffn;
const MAX_TRANSACTION_RECORDS = 256;
const MAX_NAMESPACE_BYTES = 128;
const MAX_RECORD_KEY_BYTES = 512;
const MAX_SCHEMA_BYTES = 256;

const PRODUCER_DIGEST_DOMAIN_V1 = encodeAsciiBytes("tz.dbproxy.producer_digest.v1\u0000");
const PRODUCER_SKIP_DIGEST_DOMAIN_V1 = encodeAsciiBytes("tz.dbproxy.producer_skip.v1\u0000");

export type DbProxyProducerEnforcementMode = "enforce" | "observe_only";
export type DbProxyProducerResultStatus = "applied" | "duplicate" | "skipped";

export interface DbProxyProducerStreamState {
  readonly producerId: string;
  readonly ownerEpoch: bigint;
  readonly activeEpoch: bigint;
  readonly retiredThrough: bigint;
  readonly observedRetiredThrough: bigint;
  readonly sealedMaxEpoch: bigint;
  readonly maxUnackedWindow: bigint;
  readonly enforcementMode: DbProxyProducerEnforcementMode;
  readonly highestRecordedSeq: bigint;
  readonly streamEra: bigint;
}

export interface DbProxyOpenProducerStreamRequest {
  readonly producerId: string;
  readonly ownerEpoch: bigint;
  readonly maxUnackedWindow?: bigint;
  readonly enforcementMode?: DbProxyProducerEnforcementMode;
  readonly streamEra?: bigint;
}

export interface DbProxyProducerMultiTransactionalWrite {
  readonly producerId: string;
  readonly ownerEpoch: bigint;
  readonly epoch: bigint;
  readonly seq: bigint;
  /** 可选：若省略则由 SDK 按规范请求体自动计算；若提供则校验与规范摘要一致。 */
  readonly requestDigest?: Uint8Array;
  readonly writes: readonly DbProxyTransactionalRecordWrite[];
  readonly result: Uint8Array;
  /** 可选：携带跨机器租约写入凭证以在同事务内校验活跃未过期租约。 */
  readonly leaseFences?: readonly DbProxyLeaseFenceToken[];
  /** 可选：服务端流权威代次；数据库回退旋转后旧代次或省略代次的写入方将被隔离拒绝。 */
  readonly streamEra?: bigint;
}

export interface DbProxyResolvedProducerMultiTransactionalWrite
  extends DbProxyProducerMultiTransactionalWrite {
  readonly requestDigest: Uint8Array;
}

export type DbProxyProducerMultiTransactionResult =
  | {
      readonly operationId: string;
      readonly status: "applied" | "duplicate";
      readonly records: readonly DbProxyMultiTransactionRecordReceipt[];
      readonly result: Uint8Array;
    }
  | {
      readonly operationId: string;
      readonly status: "skipped";
      readonly skipReason: string;
    };

export interface DbProxyGetProducerStreamResultRequest {
  readonly producerId: string;
  readonly epoch: bigint;
  readonly seq: bigint;
  readonly ownerEpoch?: bigint;
  readonly streamEra?: bigint;
}

export type DbProxyProducerStreamResult =
  | {
      readonly operationId: string;
      readonly producerId: string;
      readonly epoch: bigint;
      readonly seq: bigint;
      readonly opKind: string;
      readonly requestDigest: Uint8Array;
      readonly status: "applied";
      readonly records: readonly DbProxyMultiTransactionRecordReceipt[];
      readonly result: Uint8Array;
    }
  | {
      readonly operationId: string;
      readonly producerId: string;
      readonly epoch: bigint;
      readonly seq: bigint;
      readonly opKind: string;
      readonly requestDigest: Uint8Array;
      readonly status: "skipped";
      readonly skipReason: string;
    };

export interface DbProxySkipProducerStreamSeqRequest {
  readonly producerId: string;
  readonly ownerEpoch: bigint;
  readonly epoch: bigint;
  readonly seq: bigint;
  readonly reason: string;
  readonly streamEra?: bigint;
}

export type DbProxySkipProducerStreamSeqResult =
  | {
      readonly operationId: string;
      readonly status: "skipped" | "duplicate";
      readonly skipReason: string;
    }
  | {
      readonly operationId: string;
      readonly status: "applied";
      readonly requestDigest: Uint8Array;
      readonly records: readonly DbProxyMultiTransactionRecordReceipt[];
      readonly result: Uint8Array;
    };

export interface DbProxyAdvanceProducerWatermarkRequest {
  readonly producerId: string;
  readonly ownerEpoch: bigint;
  readonly epoch: bigint;
  readonly expectedW: bigint;
  readonly newW: bigint;
  readonly streamEra?: bigint;
}

export interface DbProxyAdvanceProducerWatermarkResult {
  readonly retiredThrough: bigint;
  readonly observedRetiredThrough: bigint;
  readonly advanced: boolean;
}

export interface DbProxySealProducerEpochRequest {
  readonly producerId: string;
  readonly ownerEpoch: bigint;
  readonly epoch: bigint;
  readonly lastSeq: bigint;
  readonly streamEra?: bigint;
}

export interface DbProxySealProducerEpochResult {
  readonly sealedMaxEpoch: bigint;
  readonly retiredThrough: bigint;
  readonly alreadySealed: boolean;
}

export interface DbProxyRotateProducerStreamEraRequest {
  readonly reason: string;
}

export interface DbProxyRotateProducerStreamEraResult {
  readonly previousStreamEra: bigint;
  readonly newStreamEra: bigint;
  readonly isolatedStreams: bigint;
  readonly rotatedAtUnixMs: bigint;
}

export interface DbProxyCanonicalDigest {
  readonly bytes: Uint8Array;
  readonly hex: string;
}

/** 判断操作号是否属于生产者水位线保留命名空间。 / Returns true if operationId uses the reserved watermark prefix. */
export function IsReservedProducerOperationId(operationId: string): boolean {
  return typeof operationId === "string" && operationId.startsWith(DBPROXY_PRODUCER_OPERATION_ID_PREFIX);
}

/** 校验 `producerId` 仅含 ASCII `[A-Za-z0-9._-]` 且长度在 `1..=128` 内。 / Validates producerId characters and length. */
export function ValidateProducerId(producerId: string): string {
  if (typeof producerId !== "string" || producerId.length === 0 || producerId.length > DBPROXY_MAX_PRODUCER_ID_BYTES) {
    throw new TypeError(`producerId must be 1..${DBPROXY_MAX_PRODUCER_ID_BYTES} ASCII bytes`);
  }
  if (!/^[A-Za-z0-9._-]+$/.test(producerId)) {
    throw new TypeError("producerId must contain only ASCII [A-Za-z0-9._-]");
  }
  return producerId;
}

/** 将 `(producerId, epoch, seq)` 映射为保留命名空间操作号 `tz:ps:v1:<producerId>:<epoch>:<seq>`。 */
export function FormatProducerOperationId(producerId: string, epoch: bigint, seq: bigint): string {
  const validProducer = ValidateProducerId(producerId);
  const validEpoch = requirePositivePersistedInt64(epoch, "producer.epoch");
  const validSeq = requirePositivePersistedInt64(seq, "producer.seq");
  return `${DBPROXY_PRODUCER_OPERATION_ID_PREFIX}${validProducer}:${validEpoch.toString()}:${validSeq.toString()}`;
}

/** 解析规范保留命名空间操作号（拒绝前导零或非法字段）。 */
export function ParseProducerOperationId(
  operationId: string,
): { readonly producerId: string; readonly epoch: bigint; readonly seq: bigint } {
  if (!IsReservedProducerOperationId(operationId)) {
    throw new TypeError("operationId does not start with reserved producer prefix");
  }
  const parts = operationId.slice(DBPROXY_PRODUCER_OPERATION_ID_PREFIX.length).split(":");
  if (parts.length !== 3) {
    throw new TypeError("malformed reserved producer operationId");
  }
  const producerId = ValidateProducerId(parts[0]);
  if (!/^[1-9][0-9]*$/.test(parts[1]) || !/^[1-9][0-9]*$/.test(parts[2])) {
    throw new TypeError("producer operationId epoch/seq must be canonical positive integers");
  }
  const epoch = requirePositivePersistedInt64(BigInt(parts[1]), "producer.epoch");
  const seq = requirePositivePersistedInt64(BigInt(parts[2]), "producer.seq");
  return { producerId, epoch, seq };
}

/**
 * 计算与 Rust `compute_producer_multi_transaction_digest` 逐字节一致的 SHA-256 规范化摘要。
 * Computes the canonical SHA-256 digest byte-for-byte identical to Rust `compute_producer_multi_transaction_digest`.
 */
export function ComputeProducerMultiTransactionDigest(
  writes: readonly DbProxyTransactionalRecordWrite[],
  result: Uint8Array,
): DbProxyCanonicalDigest {
  if (!Array.isArray(writes) || writes.length === 0 || writes.length > MAX_TRANSACTION_RECORDS) {
    throw new RangeError(`producer writes must contain 1..${MAX_TRANSACTION_RECORDS} records`);
  }
  const normalized = writes.map((write) => ({
    namespaceBytes: encodeValidatedText(write.record.namespace, "record.namespace", MAX_NAMESPACE_BYTES),
    keyBytes: encodeValidatedText(write.record.key, "record.key", MAX_RECORD_KEY_BYTES),
    namespace: write.record.namespace,
    key: write.record.key,
    schemaBytes: encodeValidatedText(write.schema, "transactionalRecord.schema", MAX_SCHEMA_BYTES),
    schemaVersion: requireUint32(write.schemaVersion, "transactionalRecord.schemaVersion"),
    expectedRevision: requireNonNegativePersistedInt64(
      write.expectedRevision,
      "transactionalRecord.expectedRevision",
    ),
    payload: copyBytes(write.payload),
    updatedAtUnixMs: requireNonNegativePersistedInt64(
      write.updatedAtUnixMs,
      "transactionalRecord.updatedAtUnixMs",
    ),
  }));
  normalized.sort((a, b) => compareUtf8(a.namespace, b.namespace) || compareUtf8(a.key, b.key));
  for (let i = 1; i < normalized.length; i += 1) {
    if (
      normalized[i - 1].namespace === normalized[i].namespace
      && normalized[i - 1].key === normalized[i].key
    ) {
      throw new TypeError("producer writes cannot contain duplicate records");
    }
  }
  const resultBytes = copyBytes(result);
  const opKindBytes = encodeAsciiBytes(DBPROXY_PRODUCER_MULTI_TRANSACTION_OP_KIND);

  const chunks: Uint8Array[] = [
    PRODUCER_DIGEST_DOMAIN_V1,
    encodeUint32Be(opKindBytes.byteLength),
    opKindBytes,
    encodeUint32Be(normalized.length),
  ];
  for (const write of normalized) {
    chunks.push(
      encodeUint32Be(write.namespaceBytes.byteLength),
      write.namespaceBytes,
      encodeUint32Be(write.keyBytes.byteLength),
      write.keyBytes,
      encodeUint32Be(write.schemaBytes.byteLength),
      write.schemaBytes,
      encodeUint32Be(write.schemaVersion),
      encodeUint64Be(write.expectedRevision),
      encodeUint32Be(write.payload.byteLength),
      write.payload,
      encodeUint64Be(write.updatedAtUnixMs),
    );
  }
  chunks.push(encodeUint32Be(resultBytes.byteLength), resultBytes);

  const bytes = sha256(concatChunks(chunks));
  return { bytes, hex: FormatDigestHex(bytes) };
}

/** 计算与 Rust `compute_producer_skip_digest` 逐字节一致的跳过占位摘要。 */
export function ComputeProducerSkipDigest(reason: string): DbProxyCanonicalDigest {
  const reasonBytes = encodeValidatedText(reason, "skip.reason", DBPROXY_MAX_PRODUCER_SKIP_REASON_BYTES);
  const opKindBytes = encodeAsciiBytes(DBPROXY_PRODUCER_SKIP_OP_KIND);
  const bytes = sha256(
    concatChunks([
      PRODUCER_SKIP_DIGEST_DOMAIN_V1,
      encodeUint32Be(opKindBytes.byteLength),
      opKindBytes,
      encodeUint32Be(reasonBytes.byteLength),
      reasonBytes,
    ]),
  );
  return { bytes, hex: FormatDigestHex(bytes) };
}

/** 将 32 字节摘要格式化为 64 位小写十六进制字符串。 */
export function FormatDigestHex(digest: Uint8Array): string {
  const stable = requireDigestBytes(digest, "requestDigest");
  let hex = "";
  for (let i = 0; i < stable.byteLength; i += 1) {
    hex += stable[i].toString(16).padStart(2, "0");
  }
  return hex;
}

/** 解析 64 位十六进制摘要为 32 字节 `Uint8Array`。 */
export function ParseDigestHex(hex: string): Uint8Array {
  if (typeof hex !== "string" || hex.length !== DBPROXY_PRODUCER_DIGEST_BYTES * 2 || !/^[0-9a-fA-F]{64}$/.test(hex)) {
    throw new TypeError("requestDigest hex must be 64 hexadecimal characters");
  }
  const out = new Uint8Array(DBPROXY_PRODUCER_DIGEST_BYTES);
  for (let i = 0; i < DBPROXY_PRODUCER_DIGEST_BYTES; i += 1) {
    out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

export function requireDigestBytes(value: Uint8Array, name: string): Uint8Array {
  const copy = copyBytes(value);
  if (copy.byteLength !== DBPROXY_PRODUCER_DIGEST_BYTES) {
    throw new RangeError(`${name} must be ${DBPROXY_PRODUCER_DIGEST_BYTES} bytes`);
  }
  return copy;
}

export function requireEnforcementMode(value: string, name: string): DbProxyProducerEnforcementMode {
  if (value !== "enforce" && value !== "observe_only") {
    throw new TypeError(`${name} must be "enforce" or "observe_only"`);
  }
  return value;
}

export function requirePositivePersistedInt64(value: bigint, name: string): bigint {
  if (typeof value !== "bigint" || value < 1n || value > INT64_MAX) {
    throw new RangeError(`${name} must fit positive signed int64 (1..${INT64_MAX})`);
  }
  return value;
}

export function requireNonNegativePersistedInt64(value: bigint, name: string): bigint {
  if (typeof value !== "bigint" || value < 0n || value > INT64_MAX) {
    throw new RangeError(`${name} must fit signed int64 (0..${INT64_MAX})`);
  }
  return value;
}

export function requireMaxUnackedWindow(value: bigint, name: string): bigint {
  if (typeof value !== "bigint" || value < 1n || value > DBPROXY_MAX_CONFIGURED_UNACKED_WINDOW) {
    throw new RangeError(`${name} must be within 1..${DBPROXY_MAX_CONFIGURED_UNACKED_WINDOW}`);
  }
  return value;
}

export function requireSkipReason(value: string, name: string): string {
  encodeValidatedText(value, name, DBPROXY_MAX_PRODUCER_SKIP_REASON_BYTES);
  return value;
}

export function digestsEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.byteLength !== right.byteLength) return false;
  for (let i = 0; i < left.byteLength; i += 1) {
    if (left[i] !== right[i]) return false;
  }
  return true;
}

function encodeAsciiBytes(value: string): Uint8Array {
  const out = new Uint8Array(value.length);
  for (let i = 0; i < value.length; i += 1) {
    out[i] = value.charCodeAt(i);
  }
  return out;
}

function encodeValidatedText(value: string, name: string, maximumBytes: number): Uint8Array {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new TypeError(`${name} must be a non-empty string`);
  }
  if (value.includes("\u0000")) {
    throw new TypeError(`${name} must not contain NUL bytes`);
  }
  const encoded = encodeUtf8Strict(value);
  if (encoded.byteLength > maximumBytes) {
    throw new RangeError(`${name} exceeds ${maximumBytes} UTF-8 bytes`);
  }
  return encoded;
}

/** 严格 UTF-8 编码：拒绝孤立 UTF-16 代理项，不依赖 TextEncoder。 */
function encodeUtf8Strict(value: string): Uint8Array {
  const bytes: number[] = [];
  for (let i = 0; i < value.length; i += 1) {
    const cu = value.charCodeAt(i);
    if (cu <= 0x7f) {
      bytes.push(cu);
    } else if (cu <= 0x7ff) {
      bytes.push(0xc0 | (cu >> 6), 0x80 | (cu & 0x3f));
    } else if (cu >= 0xd800 && cu <= 0xdbff) {
      if (i + 1 >= value.length) {
        throw new TypeError("text contains an unpaired UTF-16 surrogate");
      }
      const next = value.charCodeAt(i + 1);
      if (next < 0xdc00 || next > 0xdfff) {
        throw new TypeError("text contains an unpaired UTF-16 surrogate");
      }
      const cp = 0x10000 + (((cu - 0xd800) << 10) | (next - 0xdc00));
      bytes.push(
        0xf0 | (cp >> 18),
        0x80 | ((cp >> 12) & 0x3f),
        0x80 | ((cp >> 6) & 0x3f),
        0x80 | (cp & 0x3f),
      );
      i += 1;
    } else if (cu >= 0xdc00 && cu <= 0xdfff) {
      throw new TypeError("text contains an unpaired UTF-16 surrogate");
    } else {
      bytes.push(0xe0 | (cu >> 12), 0x80 | ((cu >> 6) & 0x3f), 0x80 | (cu & 0x3f));
    }
  }
  return Uint8Array.from(bytes);
}

function compareUtf8(left: string, right: string): number {
  let i = 0;
  let j = 0;
  while (i < left.length && j < right.length) {
    const lc = left.codePointAt(i)!;
    const rc = right.codePointAt(j)!;
    if (lc !== rc) return lc < rc ? -1 : 1;
    i += lc > 0xffff ? 2 : 1;
    j += rc > 0xffff ? 2 : 1;
  }
  return left.length - right.length;
}

function requireUint32(value: number, name: string): number {
  if (!Number.isInteger(value) || value < 0 || value > 0xffff_ffff) {
    throw new RangeError(`${name} must be uint32`);
  }
  return value;
}

function copyBytes(value: Uint8Array): Uint8Array {
  if (!(value instanceof Uint8Array)) {
    throw new TypeError("DBProxy payload must be Uint8Array");
  }
  const copy = new Uint8Array(value.byteLength);
  copy.set(value);
  return copy;
}

function encodeUint32Be(value: number): Uint8Array {
  const out = new Uint8Array(4);
  out[0] = (value >>> 24) & 0xff;
  out[1] = (value >>> 16) & 0xff;
  out[2] = (value >>> 8) & 0xff;
  out[3] = value & 0xff;
  return out;
}

function encodeUint64Be(value: bigint): Uint8Array {
  const out = new Uint8Array(8);
  let remaining = value;
  for (let i = 7; i >= 0; i -= 1) {
    out[i] = Number(remaining & 0xffn);
    remaining >>= 8n;
  }
  return out;
}

function concatChunks(chunks: readonly Uint8Array[]): Uint8Array {
  let total = 0;
  for (const chunk of chunks) total += chunk.byteLength;
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

const SHA256_K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);

/** 纯 TypeScript FIPS-180-4 SHA-256，用于运行时无关规范摘要计算。 */
function sha256(message: Uint8Array): Uint8Array {
  const bitLen = BigInt(message.byteLength) * 8n;
  const paddedLen = Math.ceil((message.byteLength + 9) / 64) * 64;
  const padded = new Uint8Array(paddedLen);
  padded.set(message);
  padded[message.byteLength] = 0x80;
  const lenBytes = encodeUint64Be(bitLen);
  padded.set(lenBytes, paddedLen - 8);

  let h0 = 0x6a09e667;
  let h1 = 0xbb67ae85;
  let h2 = 0x3c6ef372;
  let h3 = 0xa54ff53a;
  let h4 = 0x510e527f;
  let h5 = 0x9b05688c;
  let h6 = 0x1f83d9ab;
  let h7 = 0x5be0cd19;

  const w = new Uint32Array(64);
  for (let offset = 0; offset < paddedLen; offset += 64) {
    for (let i = 0; i < 16; i += 1) {
      const idx = offset + i * 4;
      w[i] =
        ((padded[idx] << 24)
          | (padded[idx + 1] << 16)
          | (padded[idx + 2] << 8)
          | padded[idx + 3]) >>> 0;
    }
    for (let i = 16; i < 64; i += 1) {
      const w15 = w[i - 15];
      const w2 = w[i - 2];
      const s0 = (rotr32(w15, 7) ^ rotr32(w15, 18) ^ (w15 >>> 3)) >>> 0;
      const s1 = (rotr32(w2, 17) ^ rotr32(w2, 19) ^ (w2 >>> 10)) >>> 0;
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0;
    }

    let a = h0;
    let b = h1;
    let c = h2;
    let d = h3;
    let e = h4;
    let f = h5;
    let g = h6;
    let h = h7;

    for (let i = 0; i < 64; i += 1) {
      const s1 = (rotr32(e, 6) ^ rotr32(e, 11) ^ rotr32(e, 25)) >>> 0;
      const ch = ((e & f) ^ ((~e) & g)) >>> 0;
      const temp1 = (h + s1 + ch + SHA256_K[i] + w[i]) >>> 0;
      const s0 = (rotr32(a, 2) ^ rotr32(a, 13) ^ rotr32(a, 22)) >>> 0;
      const maj = ((a & b) ^ (a & c) ^ (b & c)) >>> 0;
      const temp2 = (s0 + maj) >>> 0;

      h = g;
      g = f;
      f = e;
      e = (d + temp1) >>> 0;
      d = c;
      c = b;
      b = a;
      a = (temp1 + temp2) >>> 0;
    }

    h0 = (h0 + a) >>> 0;
    h1 = (h1 + b) >>> 0;
    h2 = (h2 + c) >>> 0;
    h3 = (h3 + d) >>> 0;
    h4 = (h4 + e) >>> 0;
    h5 = (h5 + f) >>> 0;
    h6 = (h6 + g) >>> 0;
    h7 = (h7 + h) >>> 0;
  }

  const digest = new Uint8Array(32);
  const words = [h0, h1, h2, h3, h4, h5, h6, h7];
  for (let i = 0; i < 8; i += 1) {
    digest.set(encodeUint32Be(words[i]), i * 4);
  }
  return digest;
}

function rotr32(value: number, bits: number): number {
  return ((value >>> bits) | (value << (32 - bits))) >>> 0;
}
