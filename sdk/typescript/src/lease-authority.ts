/**
 * 跨机器租约控制面（LeaseAuthority）与 DBProxy 通用写入凭证（LeaseFenceToken）的运行时无关 TypeScript 契约。
 * 不依赖 `node:*` 或 `TextEncoder`，可在裸 V8、Node 和浏览器中保持确定性校验与排序语义。
 *
 * Runtime-neutral TypeScript contract for cross-machine LeaseAuthority and DBProxy write fencing tokens.
 * Zero `node:*` or `TextEncoder` dependencies; deterministic UTF-8 validation and lock-order sorting.
 */

export const DBPROXY_LEASE_FENCING_CAPABILITY = "lease_fencing_v1";
export const DBPROXY_MAX_LEASE_FENCES = 32;
export const DBPROXY_MAX_LEASE_RESOURCE_TYPE_BYTES = 128;
export const DBPROXY_MAX_LEASE_RESOURCE_ID_BYTES = 256;
export const DBPROXY_MAX_LEASE_OWNER_INSTANCE_BYTES = 256;
export const DBPROXY_MAX_LEASE_REQUEST_ID_BYTES = 256;
export const DBPROXY_MAX_LEASE_ROTATION_REASON_BYTES = 256;
export const DBPROXY_MAX_LEASE_TTL_MS = 3_600_000n;

const INT64_MAX = 0x7fff_ffff_ffff_ffffn;

export type DbProxyLeaseState = "pending" | "active" | "released";

export interface DbProxyLeaseFenceToken {
  readonly resourceType: string;
  readonly resourceId: string;
  readonly authorityEra: bigint;
  readonly epoch: bigint;
  readonly ownerInstance: string;
}

export interface DbProxyLeaseRecord {
  readonly tenantId: string;
  readonly resourceType: string;
  readonly resourceId: string;
  readonly authorityEra: bigint;
  readonly epoch: bigint;
  readonly ownerInstance: string;
  readonly state: DbProxyLeaseState;
  readonly expiresAtUnixMs: bigint;
  readonly revision: bigint;
  readonly authorityNowUnixMs: bigint;
}

export interface DbProxyLeaseMutationResult {
  readonly lease: DbProxyLeaseRecord;
  readonly idempotentReplay: boolean;
}

export interface DbProxyAcquireLeaseRequest {
  readonly resourceType: string;
  readonly resourceId: string;
  readonly ownerInstance: string;
  readonly ttlMs: bigint;
  readonly pendingTtlMs: bigint;
  readonly requestId: string;
}

export interface DbProxyActivateLeaseRequest {
  readonly resourceType: string;
  readonly resourceId: string;
  readonly authorityEra: bigint;
  readonly epoch: bigint;
  readonly ownerInstance: string;
  readonly requestId: string;
}

export interface DbProxyRenewLeaseRequest {
  readonly resourceType: string;
  readonly resourceId: string;
  readonly authorityEra: bigint;
  readonly epoch: bigint;
  readonly ownerInstance: string;
  readonly ttlMs: bigint;
  readonly requestId: string;
}

export interface DbProxyReleaseLeaseRequest {
  readonly resourceType: string;
  readonly resourceId: string;
  readonly authorityEra: bigint;
  readonly epoch: bigint;
  readonly ownerInstance: string;
  readonly requestId: string;
}

export interface DbProxyGetLeaseRequest {
  readonly resourceType: string;
  readonly resourceId: string;
}

export interface DbProxyGetLeaseResult {
  readonly lease?: DbProxyLeaseRecord;
  readonly authorityEra: bigint;
  readonly authorityWritable: boolean;
  readonly authorityNowUnixMs: bigint;
}

export interface DbProxyRotateLeaseAuthorityEraRequest {
  readonly reason: string;
}

export interface DbProxyRotateLeaseAuthorityEraResult {
  readonly previousAuthorityEra: bigint;
  readonly newAuthorityEra: bigint;
  readonly invalidatedLeases: bigint;
  readonly rotatedAtUnixMs: bigint;
}

/** 从权威租约快照构造供 DBProxy 受保护写使用的 `LeaseFenceToken`。 */
export function LeaseRecordToFenceToken(lease: DbProxyLeaseRecord): DbProxyLeaseFenceToken {
  const cloned = cloneLeaseRecord(lease);
  return {
    resourceType: cloned.resourceType,
    resourceId: cloned.resourceId,
    authorityEra: cloned.authorityEra,
    epoch: cloned.epoch,
    ownerInstance: cloned.ownerInstance,
  };
}

/**
 * 校验并按确定性 `(resourceType, resourceId)` UTF-8 字节序规范化租约凭证数组：
 * 完全相同的重复凭证去重，同一资源携带冲突凭证立即抛出 `TypeError`。
 *
 * Validates and normalizes `LeaseFenceToken` arrays in deterministic UTF-8 order,
 * deduplicating identical entries and rejecting conflicting tokens for the same resource.
 */
export function NormalizeLeaseFences(
  fences: readonly DbProxyLeaseFenceToken[],
): DbProxyLeaseFenceToken[] {
  if (!Array.isArray(fences)) {
    throw new TypeError("leaseFences must be an array");
  }
  if (fences.length > DBPROXY_MAX_LEASE_FENCES) {
    throw new RangeError(`leaseFences cannot exceed ${DBPROXY_MAX_LEASE_FENCES} entries`);
  }
  const cloned = fences.map(cloneLeaseFenceToken);
  cloned.sort(
    (left, right) =>
      compareUtf8(left.resourceType, right.resourceType)
      || compareUtf8(left.resourceId, right.resourceId)
      || compareBigInt(left.authorityEra, right.authorityEra)
      || compareBigInt(left.epoch, right.epoch)
      || compareUtf8(left.ownerInstance, right.ownerInstance),
  );
  const normalized: DbProxyLeaseFenceToken[] = [];
  for (const token of cloned) {
    const previous = normalized[normalized.length - 1];
    if (previous) {
      if (
        previous.resourceType === token.resourceType
        && previous.resourceId === token.resourceId
      ) {
        if (
          previous.authorityEra === token.authorityEra
          && previous.epoch === token.epoch
          && previous.ownerInstance === token.ownerInstance
        ) {
          continue;
        }
        throw new TypeError("leaseFences contains conflicting tokens for the same resource");
      }
    }
    normalized.push(token);
  }
  return normalized;
}

export function cloneOptionalLeaseFences(
  fences: readonly DbProxyLeaseFenceToken[] | undefined,
): DbProxyLeaseFenceToken[] | undefined {
  if (fences === undefined) {
    return undefined;
  }
  const normalized = NormalizeLeaseFences(fences);
  return normalized.length === 0 ? undefined : normalized;
}

export function cloneAcquireLeaseRequest(
  request: DbProxyAcquireLeaseRequest,
): DbProxyAcquireLeaseRequest {
  if (!request || typeof request !== "object") {
    throw new TypeError("acquireLease request is required");
  }
  return {
    resourceType: requireLeaseText(
      request.resourceType,
      "lease.resourceType",
      DBPROXY_MAX_LEASE_RESOURCE_TYPE_BYTES,
    ),
    resourceId: requireLeaseText(
      request.resourceId,
      "lease.resourceId",
      DBPROXY_MAX_LEASE_RESOURCE_ID_BYTES,
    ),
    ownerInstance: requireLeaseText(
      request.ownerInstance,
      "lease.ownerInstance",
      DBPROXY_MAX_LEASE_OWNER_INSTANCE_BYTES,
    ),
    ttlMs: requireLeaseTtlMs(request.ttlMs, "lease.ttlMs"),
    pendingTtlMs: requireLeaseTtlMs(request.pendingTtlMs, "lease.pendingTtlMs"),
    requestId: requireLeaseText(
      request.requestId,
      "lease.requestId",
      DBPROXY_MAX_LEASE_REQUEST_ID_BYTES,
    ),
  };
}

export function cloneActivateLeaseRequest(
  request: DbProxyActivateLeaseRequest,
): DbProxyActivateLeaseRequest {
  if (!request || typeof request !== "object") {
    throw new TypeError("activateLease request is required");
  }
  return {
    resourceType: requireLeaseText(
      request.resourceType,
      "lease.resourceType",
      DBPROXY_MAX_LEASE_RESOURCE_TYPE_BYTES,
    ),
    resourceId: requireLeaseText(
      request.resourceId,
      "lease.resourceId",
      DBPROXY_MAX_LEASE_RESOURCE_ID_BYTES,
    ),
    authorityEra: requirePositiveInt64(request.authorityEra, "lease.authorityEra"),
    epoch: requirePositiveInt64(request.epoch, "lease.epoch"),
    ownerInstance: requireLeaseText(
      request.ownerInstance,
      "lease.ownerInstance",
      DBPROXY_MAX_LEASE_OWNER_INSTANCE_BYTES,
    ),
    requestId: requireLeaseText(
      request.requestId,
      "lease.requestId",
      DBPROXY_MAX_LEASE_REQUEST_ID_BYTES,
    ),
  };
}

export function cloneRenewLeaseRequest(
  request: DbProxyRenewLeaseRequest,
): DbProxyRenewLeaseRequest {
  if (!request || typeof request !== "object") {
    throw new TypeError("renewLease request is required");
  }
  return {
    resourceType: requireLeaseText(
      request.resourceType,
      "lease.resourceType",
      DBPROXY_MAX_LEASE_RESOURCE_TYPE_BYTES,
    ),
    resourceId: requireLeaseText(
      request.resourceId,
      "lease.resourceId",
      DBPROXY_MAX_LEASE_RESOURCE_ID_BYTES,
    ),
    authorityEra: requirePositiveInt64(request.authorityEra, "lease.authorityEra"),
    epoch: requirePositiveInt64(request.epoch, "lease.epoch"),
    ownerInstance: requireLeaseText(
      request.ownerInstance,
      "lease.ownerInstance",
      DBPROXY_MAX_LEASE_OWNER_INSTANCE_BYTES,
    ),
    ttlMs: requireLeaseTtlMs(request.ttlMs, "lease.ttlMs"),
    requestId: requireLeaseText(
      request.requestId,
      "lease.requestId",
      DBPROXY_MAX_LEASE_REQUEST_ID_BYTES,
    ),
  };
}

export function cloneReleaseLeaseRequest(
  request: DbProxyReleaseLeaseRequest,
): DbProxyReleaseLeaseRequest {
  if (!request || typeof request !== "object") {
    throw new TypeError("releaseLease request is required");
  }
  return {
    resourceType: requireLeaseText(
      request.resourceType,
      "lease.resourceType",
      DBPROXY_MAX_LEASE_RESOURCE_TYPE_BYTES,
    ),
    resourceId: requireLeaseText(
      request.resourceId,
      "lease.resourceId",
      DBPROXY_MAX_LEASE_RESOURCE_ID_BYTES,
    ),
    authorityEra: requirePositiveInt64(request.authorityEra, "lease.authorityEra"),
    epoch: requirePositiveInt64(request.epoch, "lease.epoch"),
    ownerInstance: requireLeaseText(
      request.ownerInstance,
      "lease.ownerInstance",
      DBPROXY_MAX_LEASE_OWNER_INSTANCE_BYTES,
    ),
    requestId: requireLeaseText(
      request.requestId,
      "lease.requestId",
      DBPROXY_MAX_LEASE_REQUEST_ID_BYTES,
    ),
  };
}

export function cloneGetLeaseRequest(request: DbProxyGetLeaseRequest): DbProxyGetLeaseRequest {
  if (!request || typeof request !== "object") {
    throw new TypeError("getLease request is required");
  }
  return {
    resourceType: requireLeaseText(
      request.resourceType,
      "lease.resourceType",
      DBPROXY_MAX_LEASE_RESOURCE_TYPE_BYTES,
    ),
    resourceId: requireLeaseText(
      request.resourceId,
      "lease.resourceId",
      DBPROXY_MAX_LEASE_RESOURCE_ID_BYTES,
    ),
  };
}

export function cloneRotateLeaseAuthorityEraRequest(
  request: DbProxyRotateLeaseAuthorityEraRequest,
): DbProxyRotateLeaseAuthorityEraRequest {
  if (!request || typeof request !== "object") {
    throw new TypeError("rotateLeaseAuthorityEra request is required");
  }
  return {
    reason: requireLeaseText(
      request.reason,
      "lease.rotationReason",
      DBPROXY_MAX_LEASE_ROTATION_REASON_BYTES,
    ),
  };
}

export function cloneLeaseRecord(record: DbProxyLeaseRecord): DbProxyLeaseRecord {
  if (!record || typeof record !== "object") {
    throw new TypeError("lease record is missing");
  }
  return {
    tenantId: requireLeaseText(record.tenantId, "lease.tenantId", DBPROXY_MAX_LEASE_RESOURCE_ID_BYTES),
    resourceType: requireLeaseText(
      record.resourceType,
      "lease.resourceType",
      DBPROXY_MAX_LEASE_RESOURCE_TYPE_BYTES,
    ),
    resourceId: requireLeaseText(
      record.resourceId,
      "lease.resourceId",
      DBPROXY_MAX_LEASE_RESOURCE_ID_BYTES,
    ),
    authorityEra: requirePositiveInt64(record.authorityEra, "lease.authorityEra"),
    epoch: requirePositiveInt64(record.epoch, "lease.epoch"),
    ownerInstance: requireLeaseText(
      record.ownerInstance,
      "lease.ownerInstance",
      DBPROXY_MAX_LEASE_OWNER_INSTANCE_BYTES,
    ),
    state: requireLeaseState(record.state, "lease.state"),
    expiresAtUnixMs: requireNonNegativeInt64(record.expiresAtUnixMs, "lease.expiresAtUnixMs"),
    revision: requirePositiveInt64(record.revision, "lease.revision"),
    authorityNowUnixMs: requireNonNegativeInt64(
      record.authorityNowUnixMs,
      "lease.authorityNowUnixMs",
    ),
  };
}

export function cloneLeaseMutationResult(
  result: DbProxyLeaseMutationResult,
): DbProxyLeaseMutationResult {
  if (!result || typeof result !== "object" || typeof result.idempotentReplay !== "boolean") {
    throw new TypeError("lease mutation result is invalid");
  }
  return {
    lease: cloneLeaseRecord(result.lease),
    idempotentReplay: result.idempotentReplay,
  };
}

export function cloneGetLeaseResult(result: DbProxyGetLeaseResult): DbProxyGetLeaseResult {
  if (!result || typeof result !== "object" || typeof result.authorityWritable !== "boolean") {
    throw new TypeError("getLease result is invalid");
  }
  return {
    lease: result.lease === undefined ? undefined : cloneLeaseRecord(result.lease),
    authorityEra: requirePositiveInt64(result.authorityEra, "getLease.authorityEra"),
    authorityWritable: result.authorityWritable,
    authorityNowUnixMs: requireNonNegativeInt64(
      result.authorityNowUnixMs,
      "getLease.authorityNowUnixMs",
    ),
  };
}

export function cloneRotateLeaseAuthorityEraResult(
  result: DbProxyRotateLeaseAuthorityEraResult,
): DbProxyRotateLeaseAuthorityEraResult {
  if (!result || typeof result !== "object") {
    throw new TypeError("rotateLeaseAuthorityEra result is invalid");
  }
  const previousAuthorityEra = requirePositiveInt64(
    result.previousAuthorityEra,
    "rotateLeaseAuthorityEra.previousAuthorityEra",
  );
  const newAuthorityEra = requirePositiveInt64(
    result.newAuthorityEra,
    "rotateLeaseAuthorityEra.newAuthorityEra",
  );
  if (newAuthorityEra <= previousAuthorityEra) {
    throw new TypeError("rotateLeaseAuthorityEra did not advance authorityEra");
  }
  return {
    previousAuthorityEra,
    newAuthorityEra,
    invalidatedLeases: requireNonNegativeInt64(
      result.invalidatedLeases,
      "rotateLeaseAuthorityEra.invalidatedLeases",
    ),
    rotatedAtUnixMs: requireNonNegativeInt64(
      result.rotatedAtUnixMs,
      "rotateLeaseAuthorityEra.rotatedAtUnixMs",
    ),
  };
}

function cloneLeaseFenceToken(token: DbProxyLeaseFenceToken): DbProxyLeaseFenceToken {
  if (!token || typeof token !== "object") {
    throw new TypeError("lease fence token is required");
  }
  return {
    resourceType: requireLeaseText(
      token.resourceType,
      "leaseFence.resourceType",
      DBPROXY_MAX_LEASE_RESOURCE_TYPE_BYTES,
    ),
    resourceId: requireLeaseText(
      token.resourceId,
      "leaseFence.resourceId",
      DBPROXY_MAX_LEASE_RESOURCE_ID_BYTES,
    ),
    authorityEra: requirePositiveInt64(token.authorityEra, "leaseFence.authorityEra"),
    epoch: requirePositiveInt64(token.epoch, "leaseFence.epoch"),
    ownerInstance: requireLeaseText(
      token.ownerInstance,
      "leaseFence.ownerInstance",
      DBPROXY_MAX_LEASE_OWNER_INSTANCE_BYTES,
    ),
  };
}

function requireLeaseState(value: string, name: string): DbProxyLeaseState {
  if (value !== "pending" && value !== "active" && value !== "released") {
    throw new TypeError(`${name} must be "pending", "active", or "released"`);
  }
  return value;
}

function requireLeaseTtlMs(value: bigint, name: string): bigint {
  if (typeof value !== "bigint" || value < 1n || value > DBPROXY_MAX_LEASE_TTL_MS) {
    throw new RangeError(`${name} must be within 1..${DBPROXY_MAX_LEASE_TTL_MS} ms`);
  }
  return value;
}

function requirePositiveInt64(value: bigint, name: string): bigint {
  if (typeof value !== "bigint" || value < 1n || value > INT64_MAX) {
    throw new RangeError(`${name} must fit positive signed int64 (1..${INT64_MAX})`);
  }
  return value;
}

function requireNonNegativeInt64(value: bigint, name: string): bigint {
  if (typeof value !== "bigint" || value < 0n || value > INT64_MAX) {
    throw new RangeError(`${name} must fit signed int64 (0..${INT64_MAX})`);
  }
  return value;
}

function requireLeaseText(value: string, name: string, maximumBytes: number): string {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new TypeError(`${name} must be a non-empty string`);
  }
  if (value.includes("\u0000")) {
    throw new TypeError(`${name} must not contain NUL bytes`);
  }
  if (utf8ByteLengthStrict(value) > maximumBytes) {
    throw new RangeError(`${name} exceeds ${maximumBytes} UTF-8 bytes`);
  }
  return value;
}

function utf8ByteLengthStrict(value: string): number {
  let length = 0;
  for (let index = 0; index < value.length; index += 1) {
    const codeUnit = value.charCodeAt(index);
    if (codeUnit <= 0x7f) {
      length += 1;
    } else if (codeUnit <= 0x7ff) {
      length += 2;
    } else if (codeUnit >= 0xd800 && codeUnit <= 0xdbff) {
      if (index + 1 >= value.length) {
        throw new TypeError("text contains an unpaired UTF-16 surrogate");
      }
      const next = value.charCodeAt(index + 1);
      if (next < 0xdc00 || next > 0xdfff) {
        throw new TypeError("text contains an unpaired UTF-16 surrogate");
      }
      length += 4;
      index += 1;
    } else if (codeUnit >= 0xdc00 && codeUnit <= 0xdfff) {
      throw new TypeError("text contains an unpaired UTF-16 surrogate");
    } else {
      length += 3;
    }
  }
  return length;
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

function compareBigInt(left: bigint, right: bigint): number {
  return left < right ? -1 : left > right ? 1 : 0;
}
