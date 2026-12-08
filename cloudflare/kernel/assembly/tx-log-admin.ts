// Admin-key-gated operator routes for per-tenant triggerless TxLog cutover (Phase 2d).
// Mounted in `src/index.ts` alongside `checkpoints.ts`, respecting multi-region `tenantStub` placement.
//
// Operator routes (authenticated via `GONVEX_ADMIN_KEY`, fails closed 404 without it):
//   GET  /_gonvex/tx-log/status?tenant=<id>[&region=...&locationHint=...]
//   POST /_gonvex/tx-log/mode   body `{ tenant, mode: "triggers"|"dual"|"triggerless", force?, sinceTxSeq?, sinceSyncRevision?, region?, locationHint? }`
//   POST /_gonvex/tx-log/verify body `{ tenant, sinceTxSeq?, sinceSyncRevision?, region?, locationHint? }`

import { isValidTenantSegment } from "../checkpoint/index";
import type { ParityReport, TxLogMode } from "../tx-log/index";
import { isMultiRegionEnv, tenantStub, type ResidencyEnv, type TenantPlacement } from "./residency";

export interface TxLogAdminEnv extends ResidencyEnv {
  /** Admin bearer key gating `/_gonvex/tx-log/*` operator endpoints. */
  GONVEX_ADMIN_KEY?: string;
  CONTROL?: DurableObjectNamespace;
  TENANT?: DurableObjectNamespace;
}

export interface TxLogStatus {
  readonly mode: TxLogMode;
  readonly txSeq: number;
  readonly legacyTriggerCount: number;
  readonly txLogEnabled: boolean;
}

export interface TxLogModeRequest {
  readonly mode: TxLogMode;
  readonly force?: boolean;
  readonly sinceTxSeq?: number;
  readonly sinceSyncRevision?: number;
}

export interface TxLogModeResult {
  readonly ok: boolean;
  readonly status: number;
  readonly mode: TxLogMode;
  readonly txSeq: number;
  readonly legacyTriggerCount: number;
  readonly txLogEnabled: boolean;
  readonly triggersDropped?: number;
  readonly parity?: ParityReport;
  readonly error?: string;
}

export interface TxLogVerifyRequest {
  readonly sinceTxSeq?: number;
  readonly sinceSyncRevision?: number;
}

export interface TxLogVerifyResult extends ParityReport {
  readonly mode: TxLogMode;
  readonly legacyTriggerCount: number;
}

export interface TxLogTenantPort {
  operatorTxLogStatus(): Promise<TxLogStatus>;
  operatorTxLogMode(options: TxLogModeRequest): Promise<TxLogModeResult>;
  operatorTxLogVerify(options?: TxLogVerifyRequest): Promise<TxLogVerifyResult>;
}

const VALID_MODES = new Set<string>(["triggers", "dual", "triggerless"]);

function sameText(left: string, right: string): boolean {
  const a = new TextEncoder().encode(left);
  const b = new TextEncoder().encode(right);
  return a.byteLength === b.byteLength && crypto.subtle.timingSafeEqual(a, b);
}

const noStoreJson = (body: unknown, status = 200): Response =>
  Response.json(body, { status, headers: { "cache-control": "no-store" } });

async function resolveTxLogPlacement(
  env: TxLogAdminEnv,
  tenantId: string,
  explicit: { region?: string; locationHint?: string },
): Promise<TenantPlacement | undefined> {
  if (explicit.region !== undefined || explicit.locationHint !== undefined) {
    return {
      region: explicit.region ?? null,
      locationHint: explicit.locationHint ?? null,
    };
  }
  if (isMultiRegionEnv(env) && env.CONTROL) {
    const control = (env.CONTROL as unknown as {
      getByName(name: string): {
        operatorBackupTenants(): Promise<Array<{ projectId: string; tenantId: string; region?: string | null; locationHint?: string | null }>>;
      };
    }).getByName("control");
    const tenants = await control.operatorBackupTenants();
    for (let i = 0; i < tenants.length; i++) {
      const candidate = tenants[i]!;
      if (candidate.tenantId === tenantId) {
        return { region: candidate.region ?? null, locationHint: candidate.locationHint ?? null };
      }
    }
  }
  return undefined;
}

const tenantStubFor = (env: TxLogAdminEnv, tenantId: string, placement?: TenantPlacement): TxLogTenantPort =>
  tenantStub<TxLogTenantPort>(env as { TENANT: DurableObjectNamespace } & ResidencyEnv, tenantId, placement);

function readNonNegativeInt(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isInteger(value) && value >= 0) return value;
  return undefined;
}

function readTenantFromBody(body: Record<string, unknown>): string {
  if (typeof body.tenant === "string") return body.tenant.trim();
  if (typeof body.tenantId === "string") return body.tenantId.trim();
  return "";
}

/**
 * Handles operator TxLog cutover routes `/_gonvex/tx-log/status`, `/_gonvex/tx-log/mode`, and
 * `/_gonvex/tx-log/verify`. Returns `null` for any other path. Fails closed with 404 when
 * `GONVEX_ADMIN_KEY` is absent or does not match.
 */
export async function handleTxLogAdminRequest(
  request: Request,
  env: TxLogAdminEnv,
): Promise<Response | null> {
  const url = new URL(request.url);
  const path = url.pathname;
  if (path !== "/_gonvex/tx-log/status" && path !== "/_gonvex/tx-log/mode" && path !== "/_gonvex/tx-log/verify") {
    return null;
  }
  if (!env.GONVEX_ADMIN_KEY || !sameText(request.headers.get("authorization") ?? "", `Bearer ${env.GONVEX_ADMIN_KEY}`)) {
    return new Response(null, { status: 404 });
  }
  if (!env.TENANT) return noStoreJson({ error: "TENANT binding is unavailable" }, 503);

  if (path === "/_gonvex/tx-log/status") {
    if (request.method !== "GET") return new Response(null, { status: 405, headers: { allow: "GET" } });
    const tenantId = (url.searchParams.get("tenant") ?? "").trim();
    if (!isValidTenantSegment(tenantId)) return noStoreJson({ error: "valid tenant query parameter is required" }, 400);
    const explicitRegion = url.searchParams.get("region") ?? undefined;
    const explicitHint = url.searchParams.get("locationHint") ?? undefined;
    let stub: TxLogTenantPort;
    try {
      const placement = await resolveTxLogPlacement(env, tenantId, {
        ...(explicitRegion !== undefined ? { region: explicitRegion } : {}),
        ...(explicitHint !== undefined ? { locationHint: explicitHint } : {}),
      });
      stub = tenantStubFor(env, tenantId, placement);
    } catch (error) {
      return noStoreJson({ error: (error as Error).message }, 400);
    }
    return noStoreJson(await stub.operatorTxLogStatus());
  }

  if (request.method !== "POST") return new Response(null, { status: 405, headers: { allow: "POST" } });
  const body = await request.json<Record<string, unknown>>().catch(() => null);
  if (body === null || typeof body !== "object" || Array.isArray(body)) {
    return noStoreJson({ error: "JSON request body is required" }, 400);
  }
  const tenantId = readTenantFromBody(body);
  if (!isValidTenantSegment(tenantId)) {
    return noStoreJson({ error: "valid tenant is required" }, 400);
  }

  const explicitRegion = typeof body.region === "string" ? body.region : undefined;
  const explicitHint = typeof body.locationHint === "string" ? body.locationHint : undefined;
  const sinceTxSeq = readNonNegativeInt(body.sinceTxSeq);
  const sinceSyncRevision = readNonNegativeInt(body.sinceSyncRevision);

  let stub: TxLogTenantPort;
  try {
    const placement = await resolveTxLogPlacement(env, tenantId, {
      ...(explicitRegion !== undefined ? { region: explicitRegion } : {}),
      ...(explicitHint !== undefined ? { locationHint: explicitHint } : {}),
    });
    stub = tenantStubFor(env, tenantId, placement);
  } catch (error) {
    return noStoreJson({ error: (error as Error).message }, 400);
  }

  if (path === "/_gonvex/tx-log/verify") {
    const verifyOpts: TxLogVerifyRequest = {
      ...(sinceTxSeq !== undefined ? { sinceTxSeq } : {}),
      ...(sinceSyncRevision !== undefined ? { sinceSyncRevision } : {}),
    };
    return noStoreJson(await stub.operatorTxLogVerify(verifyOpts));
  }

  const modeRaw = typeof body.mode === "string" ? body.mode.trim() : "";
  if (!VALID_MODES.has(modeRaw)) {
    return noStoreJson({ error: 'mode must be "triggers", "dual", or "triggerless"' }, 400);
  }
  const modeReq: TxLogModeRequest = {
    mode: modeRaw as TxLogMode,
    ...(body.force === true ? { force: true } : {}),
    ...(sinceTxSeq !== undefined ? { sinceTxSeq } : {}),
    ...(sinceSyncRevision !== undefined ? { sinceSyncRevision } : {}),
  };
  const result = await stub.operatorTxLogMode(modeReq);
  return noStoreJson(result, result.status);
}
