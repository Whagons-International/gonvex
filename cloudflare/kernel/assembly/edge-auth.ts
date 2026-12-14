// Opt-in Stateless Ed25519 Edge Auth environment wiring (Phase 2c).
// Caches imported Web Crypto keys per isolate so hot-path verification runs with
// 0 Control DO RPCs, 0 SQLite reads, and 0 per-request key-import overhead.
// Never logs or returns secret key material.

import {
  EdgeAuthVerifier,
  importPrivateKeyBase64Url,
  mintSessionToken,
  parsePublicKeyEntries,
  type EdgeMintKey,
  type EdgeSessionClaims,
} from "../edge-auth/index";
import type { TenantSession } from "../session/ports";

export const DEFAULT_EDGE_AUTH_TTL_SEC = 900;
const MIN_EDGE_AUTH_TTL_SEC = 60;
const MAX_EDGE_AUTH_TTL_SEC = 3600;

/** Internal router-to-gateway header carrying edge-verified claims (stripped from untrusted client requests). */
export const EDGE_CLAIMS_HEADER = "x-gonvex-edge-claims";

export interface EdgeAuthEnv {
  /** Base64url PKCS#8 DER (or 32-byte seed) Ed25519 signing private key. Secret — never log. */
  GONVEX_EDGE_AUTH_PRIVATE_KEY?: string;
  /** Key identifier (`kid`) embedded in minted `wlt1.` tokens. */
  GONVEX_EDGE_AUTH_KID?: string;
  /**
   * Public Ed25519 verification keys for stateless edge verification.
   * Accepts comma-separated `kid:base64url(raw32)` pairs OR a JSON object `{"kid":"base64url(raw32)"}`.
   */
  GONVEX_EDGE_AUTH_PUBLIC_KEYS?: string;
  /** Optional TTL in seconds for minted `wlt1.` tokens (default 900, clamped 60..3600). */
  GONVEX_EDGE_AUTH_TTL_SEC?: string;
  /** Optional comma-separated revoked token JTIs fenced at isolate init. */
  GONVEX_EDGE_AUTH_REVOKED_JTIS?: string;
}

export interface MintedEdgeToken {
  readonly token: string;
  readonly kid: string;
  readonly expiresAtMs: number;
  readonly expiresInSec: number;
  readonly visibilityClass: string;
  readonly isAdmin: boolean;
}

export function edgeAuthSigningConfigured(env: EdgeAuthEnv): boolean {
  return Boolean(env.GONVEX_EDGE_AUTH_PRIVATE_KEY?.trim() && env.GONVEX_EDGE_AUTH_KID?.trim());
}

export function edgeAuthVerifyConfigured(env: EdgeAuthEnv): boolean {
  return Boolean(env.GONVEX_EDGE_AUTH_PUBLIC_KEYS?.trim());
}

export function edgeAuthTtlSec(env: EdgeAuthEnv): number {
  const raw = env.GONVEX_EDGE_AUTH_TTL_SEC?.trim();
  if (!raw) return DEFAULT_EDGE_AUTH_TTL_SEC;
  const n = Number(raw);
  if (!Number.isFinite(n)) return DEFAULT_EDGE_AUTH_TTL_SEC;
  const sec = Math.trunc(n);
  if (sec < MIN_EDGE_AUTH_TTL_SEC) return MIN_EDGE_AUTH_TTL_SEC;
  if (sec > MAX_EDGE_AUTH_TTL_SEC) return MAX_EDGE_AUTH_TTL_SEC;
  return sec;
}

// Per-isolate cached signing key and verifier (avoids Web Crypto importKey on every request).
let cachedMint: { readonly kid: string; readonly material: string; readonly promise: Promise<EdgeMintKey> } | null = null;
let cachedVerify: { readonly rawKeys: string; readonly rawRevoked: string; readonly promise: Promise<EdgeAuthVerifier> } | null = null;

/** Test seam: clears per-isolate cached Ed25519 keys and revocation state. */
export function resetEdgeAuthCache(): void {
  cachedMint = null;
  cachedVerify = null;
}

/** Imports and caches the isolate's Ed25519 signing key when configured, else `null`. */
export function edgeSigningKeyFor(env: EdgeAuthEnv): Promise<EdgeMintKey | null> {
  const kid = env.GONVEX_EDGE_AUTH_KID?.trim() ?? "";
  const material = env.GONVEX_EDGE_AUTH_PRIVATE_KEY?.trim() ?? "";
  if (!kid || !material) return Promise.resolve(null);
  if (cachedMint !== null && cachedMint.kid === kid && cachedMint.material === material) {
    return cachedMint.promise;
  }
  const promise = importPrivateKeyBase64Url(kid, material).catch((err) => {
    if (cachedMint?.promise === promise) cachedMint = null;
    throw err;
  });
  cachedMint = { kid, material, promise };
  return promise;
}

function parsePublicKeyConfig(raw: string): Array<{ readonly kid: string; readonly encoded: string }> {
  const trimmed = raw.trim();
  if (trimmed.length === 0) return [];
  if (trimmed.charCodeAt(0) === 123) { // '{' JSON object fallback: {"kid":"b64url"}
    const parsed = JSON.parse(trimmed) as unknown;
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new RangeError("GONVEX_EDGE_AUTH_PUBLIC_KEYS JSON must be an object of kid -> base64url");
    }
    const entries: Array<{ readonly kid: string; readonly encoded: string }> = [];
    const keys = Object.keys(parsed as Record<string, unknown>);
    for (let i = 0; i < keys.length; i++) {
      const kid = keys[i]!.trim();
      const val = (parsed as Record<string, unknown>)[keys[i]!];
      if (!kid || typeof val !== "string" || !val.trim()) {
        throw new RangeError("GONVEX_EDGE_AUTH_PUBLIC_KEYS entries must be non-empty kid -> base64url strings");
      }
      entries.push({ kid, encoded: val.trim() });
    }
    return entries;
  }
  return parsePublicKeyEntries(trimmed);
}

/** Imports and caches the isolate's stateless `EdgeAuthVerifier` when public keys are configured, else `null`. */
export function edgeVerifierFor(env: EdgeAuthEnv): Promise<EdgeAuthVerifier | null> {
  const rawKeys = env.GONVEX_EDGE_AUTH_PUBLIC_KEYS?.trim() ?? "";
  if (!rawKeys) return Promise.resolve(null);
  const rawRevoked = env.GONVEX_EDGE_AUTH_REVOKED_JTIS?.trim() ?? "";
  if (cachedVerify !== null && cachedVerify.rawKeys === rawKeys && cachedVerify.rawRevoked === rawRevoked) {
    return cachedVerify.promise;
  }
  const promise = (async () => {
    const verifier = new EdgeAuthVerifier();
    const entries = parsePublicKeyConfig(rawKeys);
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i]!;
      await verifier.addBase64UrlPublicKey(entry.kid, entry.encoded);
    }
    if (rawRevoked.length > 0) {
      const parts = rawRevoked.split(",");
      for (let i = 0; i < parts.length; i++) {
        const jti = parts[i]!.trim();
        if (jti.length > 0) verifier.revocations.revokeToken(jti, Number.MAX_SAFE_INTEGER);
      }
    }
    return verifier;
  })().catch((err) => {
    if (cachedVerify?.promise === promise) cachedVerify = null;
    throw err;
  });
  cachedVerify = { rawKeys, rawRevoked, promise };
  return promise;
}

/** Deterministic 64-bit FNV-1a permission fingerprint `(permsLo, permsHi)` for visibility-class binding. */
export function permissionsDigest(permissions: unknown): { readonly permsLo: number; readonly permsHi: number } {
  if (permissions === null || permissions === undefined) return { permsLo: 0, permsHi: 0 };
  const text = canonicalJson(permissions);
  if (text === "{}" || text === "[]" || text === "null") return { permsLo: 0, permsHi: 0 };
  let lo = 0x811c9dc5;
  let hi = 0x9e3779b9;
  for (let i = 0; i < text.length; i++) {
    const ch = text.charCodeAt(i);
    lo = Math.imul(lo ^ ch, 0x01000193) >>> 0;
    hi = Math.imul(hi ^ (ch + ((i & 0xff) << 8)), 0x01000193) >>> 0;
  }
  return { permsLo: lo >>> 0, permsHi: hi >>> 0 };
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) {
    const parts: string[] = [];
    for (let i = 0; i < value.length; i++) parts.push(canonicalJson(value[i]));
    return "[" + parts.join(",") + "]";
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  const parts: string[] = [];
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i]!;
    if (obj[k] === undefined) continue;
    parts.push(JSON.stringify(k) + ":" + canonicalJson(obj[k]));
  }
  return "{" + parts.join(",") + "}";
}

/**
 * Mints a `wlt1.` Ed25519 session token for an admitted, non-anonymous, non-delegated tenant session.
 * Returns `null` when signing keys are not configured or the session is ineligible.
 */
export async function mintEdgeTokenForSession(
  env: EdgeAuthEnv,
  session: TenantSession,
  options?: {
    readonly expiresAtMs?: number;
    readonly nowMs?: number;
    readonly visibilityClass?: string;
    readonly isAdmin?: boolean;
  },
): Promise<MintedEdgeToken | null> {
  if (session.anonymous || session.delegation !== null || session.developerSession !== null) return null;
  const key = await edgeSigningKeyFor(env);
  if (key === null) return null;

  const nowMs = options?.nowMs ?? Date.now();
  const iatSec = Math.floor(nowMs / 1000);
  const ttlSec = edgeAuthTtlSec(env);
  let expSec = iatSec + ttlSec;
  if (typeof options?.expiresAtMs === "number" && Number.isFinite(options.expiresAtMs)) {
    const capSec = Math.floor(options.expiresAtMs / 1000);
    if (capSec < expSec) expSec = capSec;
  }
  if (expSec <= iatSec) return null;

  const isAdmin = options?.isAdmin ?? (session.member.role === "admin" || session.member.role === "owner");
  const visibilityClass = options?.visibilityClass && options.visibilityClass.length > 0
    ? options.visibilityClass
    : (isAdmin ? "admin" : "public");

  const { permsLo, permsHi } = permissionsDigest(session.member.permissions);
  const token = await mintSessionToken(key, {
    jti: crypto.randomUUID(),
    projectId: session.identity.projectId,
    tenantId: session.route.tenantId,
    accountId: session.identity.account.id,
    memberId: session.member.id,
    role: session.member.role,
    membershipRev: session.member.membershipRevision,
    permsLo,
    permsHi,
    anonymous: false,
    ...(session.identity.authenticatedAt !== undefined ? { authenticatedAt: session.identity.authenticatedAt } : {}),
    iatSec,
    expSec,
    visibilityClass,
    ...(isAdmin ? { isAdmin: true } : {}),
  });

  return {
    token,
    kid: key.kid,
    expiresAtMs: expSec * 1000,
    expiresInSec: expSec - iatSec,
    visibilityClass,
    isAdmin,
  };
}

/** Serializes verified edge claims for trusted router-to-gateway header propagation. */
export function serializeEdgeClaimsHeader(claims: EdgeSessionClaims): string {
  return JSON.stringify(claims);
}

/** Parses verified edge claims from the trusted router-to-gateway header. */
export function parseEdgeClaimsHeader(raw: string | null): EdgeSessionClaims | null {
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as Partial<EdgeSessionClaims>;
    if (
      parsed === null ||
      typeof parsed !== "object" ||
      typeof parsed.kid !== "string" ||
      typeof parsed.jti !== "string" ||
      typeof parsed.projectId !== "string" ||
      typeof parsed.tenantId !== "string" ||
      typeof parsed.accountId !== "string" ||
      typeof parsed.memberId !== "string" ||
      typeof parsed.role !== "string" ||
      typeof parsed.membershipRev !== "number" ||
      typeof parsed.expSec !== "number"
    ) {
      return null;
    }
    return parsed as EdgeSessionClaims;
  } catch {
    return null;
  }
}
