// Data residency and per-tenant placement for Durable Objects and R2 buckets.
//
// Two modes:
// 1. Single-jurisdiction stack (default when `GONVEX_ALLOWED_REGIONS` is unset):
//    `GONVEX_JURISDICTION` (`eu` | `fedramp`) restricts every Durable Object namespace via `residentEnv` at every
//    Worker/object entry point. Call sites stay unchanged and `assertResidentObject` refuses any object outside it.
// 2. Multi-region shared stack (opt-in via `GONVEX_ALLOWED_REGIONS`, e.g. `"default,eu"`):
//    Non-tenant namespaces (Control, Gateway, Ingress, ...) stay in the stack's home jurisdiction (`GONVEX_JURISDICTION`
//    or default), while per-tenant namespaces (`TENANT`, `ACTION_HOST`) are selected per tenant via `tenantNamespace` /
//    `tenantStub` and regional files buckets via `filesBucket`. `assertResidentObject` allows only regions in
//    `GONVEX_ALLOWED_REGIONS`.
//
// In both modes, per-tenant `locationHint` provides best-effort proximity placement via `tenantStub(env, id, placement)`
// and is validated for compatibility with any hard jurisdiction (`eu` -> `weur`/`eeur`; `fedramp` -> `wnam`/`enam`).
//
// Fail closed: unknown jurisdictions, allowed regions, location hints, conflicting hints, disallowed regions, or
// missing regional R2 bucket bindings throw instead of silently falling back to the default region.
// See docs/cloudflare/data-residency.md.

/** Jurisdictions a stack or tenant may use: both Durable Objects and R2 support them. */
export const STACK_JURISDICTIONS = ["eu", "fedramp"] as const;
export type StackJurisdiction = typeof STACK_JURISDICTIONS[number];

/** Official Cloudflare Durable Object location hints for best-effort proximity placement. */
export const LOCATION_HINTS = ["wnam", "enam", "sam", "weur", "eeur", "apac", "oc", "afr", "me"] as const;
export type LocationHint = typeof LOCATION_HINTS[number];

/** Location hints compatible with each hard jurisdiction. Absent (`null`) is always allowed. */
export const JURISDICTION_LOCATION_HINTS: Readonly<Record<StackJurisdiction, readonly LocationHint[]>> = {
  eu: ["weur", "eeur"],
  fedramp: ["wnam", "enam"],
};

/** Values accepted in `GONVEX_ALLOWED_REGIONS`. */
export const ALLOWED_REGION_VALUES = ["default", ...STACK_JURISDICTIONS] as const;
export type AllowedRegion = typeof ALLOWED_REGION_VALUES[number];

export interface TenantPlacement {
  region?: string | null | undefined;
  locationHint?: string | null | undefined;
}

export interface ResidencyEnv {
  GONVEX_JURISDICTION?: string;
  /** Opt-in multi-region shared-stack allowlist, e.g. `"default,eu"` or `"default,eu,fedramp"`. */
  GONVEX_ALLOWED_REGIONS?: string;
}

export interface FilesBucketEnv extends ResidencyEnv {
  FILES?: R2Bucket;
  FILES_EU?: R2Bucket;
  FILES_FEDRAMP?: R2Bucket;
  GONVEX_STORAGE_BUCKET?: string;
  GONVEX_STORAGE_BUCKET_EU?: string;
  GONVEX_STORAGE_BUCKET_FEDRAMP?: string;
  [key: string]: unknown;
}

/** Durable Object namespace bindings routed per tenant rather than pinned to the stack's home jurisdiction. */
const PER_TENANT_NAMESPACES = new Set(["TENANT", "ACTION_HOST"]);

/** True when `value` is a supported Cloudflare Durable Object location hint. */
export function isLocationHint(value: unknown): value is LocationHint {
  return typeof value === "string" && (LOCATION_HINTS as readonly string[]).includes(value);
}

/**
 * Validates an optional `locationHint` and checks compatibility with `region` (a hard jurisdiction or `null`).
 * Returns `{ locationHint: null }` when absent; returns `{ error }` on unknown or conflicting hints.
 */
export function validateLocationHint(
  raw: unknown,
  region: StackJurisdiction | null,
): { locationHint: LocationHint | null } | { error: string } {
  if (raw === undefined || raw === null || raw === "") return { locationHint: null };
  if (!isLocationHint(raw)) {
    return { error: `locationHint must be one of ${LOCATION_HINTS.join(", ")}` };
  }
  if (region !== null && !JURISDICTION_LOCATION_HINTS[region].includes(raw)) {
    return { error: `locationHint ${raw} conflicts with region ${region} (allowed: ${JURISDICTION_LOCATION_HINTS[region].join(", ")})` };
  }
  return { locationHint: raw };
}

/** The stack's home jurisdiction, or `null` when the stack has none (objects are placed near their first request). */
export function stackJurisdiction(env: unknown): StackJurisdiction | null {
  const raw = (env as ResidencyEnv | null | undefined)?.GONVEX_JURISDICTION;
  if (raw === undefined || raw === null || raw === "") return null;
  if (!(STACK_JURISDICTIONS as readonly string[]).includes(raw)) {
    throw new Error(`GONVEX_JURISDICTION ${JSON.stringify(raw)} is not one of ${STACK_JURISDICTIONS.join(", ")}`);
  }
  return raw as StackJurisdiction;
}

/**
 * Parses `GONVEX_ALLOWED_REGIONS`, or returns `null` when unset (single-jurisdiction / default mode).
 * Throws (fail closed) on unknown tokens, empty values, or if `GONVEX_JURISDICTION` is excluded.
 */
export function allowedRegions(env: unknown): readonly AllowedRegion[] | null {
  const raw = (env as ResidencyEnv | null | undefined)?.GONVEX_ALLOWED_REGIONS;
  if (raw === undefined || raw === null || raw === "") return null;
  if (typeof raw !== "string") throw new Error(`GONVEX_ALLOWED_REGIONS must be a comma-separated list of ${ALLOWED_REGION_VALUES.join(", ")}`);
  const parts = raw.split(",").map((s) => s.trim()).filter((s) => s !== "");
  if (parts.length === 0) throw new Error(`GONVEX_ALLOWED_REGIONS must contain at least one of ${ALLOWED_REGION_VALUES.join(", ")}`);
  const out: AllowedRegion[] = [];
  for (let i = 0; i < parts.length; i++) {
    const token = parts[i]!;
    if (!(ALLOWED_REGION_VALUES as readonly string[]).includes(token)) {
      throw new Error(`GONVEX_ALLOWED_REGIONS entry ${JSON.stringify(token)} is not one of ${ALLOWED_REGION_VALUES.join(", ")}`);
    }
    if (!out.includes(token as AllowedRegion)) out.push(token as AllowedRegion);
  }
  const home = stackJurisdiction(env);
  if (home !== null && !out.includes(home)) {
    throw new Error(`GONVEX_JURISDICTION ${home} is not included in GONVEX_ALLOWED_REGIONS (${out.join(", ")})`);
  }
  return out;
}

/** The complete set of regions this stack may place tenant objects in. */
export function effectiveAllowedRegions(env: unknown): readonly AllowedRegion[] {
  const configured = allowedRegions(env);
  if (configured !== null) return configured;
  return [stackJurisdiction(env) ?? "default"];
}

/** True when `GONVEX_ALLOWED_REGIONS` opts this stack into multi-region shared-stack routing. */
export function isMultiRegionEnv(env: unknown): boolean {
  const configured = allowedRegions(env);
  if (configured === null) return false;
  const home: AllowedRegion = stackJurisdiction(env) ?? "default";
  return configured.length > 1 || configured[0] !== home;
}

/** Service bindings (RPC ones answer any member with a callable) are never namespaces; see origin.ts `isFetcher`. */
function isFetcher(value: unknown): boolean {
  return typeof value === "object" && value !== null && typeof (value as Fetcher).fetch === "function";
}

function isNamespace(value: unknown): value is DurableObjectNamespace {
  return typeof value === "object" && value !== null && !isFetcher(value)
    && typeof (value as DurableObjectNamespace).idFromName === "function"
    && typeof (value as DurableObjectNamespace).get === "function"
    && typeof (value as DurableObjectNamespace).jurisdiction === "function";
}

const RESIDENT = Symbol.for("gonvex.residency.env");
const cache = new WeakMap<object, object>();

/**
 * `env` with Durable Object namespaces restricted to the stack's jurisdiction. On a single-jurisdiction stack, every
 * namespace (including `TENANT`) is restricted once. On a multi-region stack (`GONVEX_ALLOWED_REGIONS`), non-tenant
 * namespaces keep the stack's home jurisdiction while per-tenant namespaces (`TENANT`, `ACTION_HOST`) stay raw so
 * `tenantNamespace` / `tenantStub` can select the tenant's jurisdiction per call.
 */
export function residentEnv<E>(env: E): E {
  if (typeof env !== "object" || env === null) return env;
  if ((env as Record<PropertyKey, unknown>)[RESIDENT]) return env;
  const jurisdiction = stackJurisdiction(env);
  const multiRegion = isMultiRegionEnv(env);
  if (!jurisdiction) return env;
  const known = cache.get(env as object);
  if (known) return known as E;
  const out: Record<PropertyKey, unknown> = { ...(env as Record<string, unknown>) };
  for (const [key, value] of Object.entries(out)) {
    if (multiRegion && PER_TENANT_NAMESPACES.has(key)) continue;
    if (isNamespace(value)) out[key] = value.jurisdiction(jurisdiction);
  }
  Object.defineProperty(out, RESIDENT, { value: jurisdiction, enumerable: false });
  cache.set(env as object, out);
  return out as E;
}

/** The jurisdiction an id carries (`undefined` when the runtime does not expose it). */
export function idJurisdiction(id: DurableObjectId | undefined): string | null | undefined {
  if (!id) return undefined;
  return "jurisdiction" in id ? (id.jurisdiction ?? null) : undefined;
}

/**
 * Throws when an object was reached outside the stack's residency policy:
 * - Single-jurisdiction stack: asserts `id.jurisdiction === GONVEX_JURISDICTION`.
 * - Multi-region stack: asserts `(id.jurisdiction ?? "default")` is in `GONVEX_ALLOWED_REGIONS`.
 */
export function assertResidentObject(ctx: unknown, env: unknown): void {
  const jurisdiction = stackJurisdiction(env);
  const allowed = allowedRegions(env);
  const id = (ctx as { id?: DurableObjectId } | null)?.id;
  const actual = idJurisdiction(id);
  // A WorkerEntrypoint/Workflow has no id; an id the runtime does not label cannot be checked here.
  if (actual === undefined) return;
  if (allowed !== null) {
    const effective: AllowedRegion = (actual ?? "default") as AllowedRegion;
    if (!allowed.includes(effective)) {
      throw new Error(`object ${id!.toString().slice(0, 12)}… is outside the stack allowed regions ${allowed.join(", ")} (${actual ?? "none"})`);
    }
    return;
  }
  if (!jurisdiction) return;
  if (actual !== jurisdiction) {
    throw new Error(`object ${id!.toString().slice(0, 12)}… is outside the stack jurisdiction ${jurisdiction} (${actual ?? "none"})`);
  }
}

/** Normalizes and validates a requested region against the stack's residency policy. */
function resolveTargetRegion(env: unknown, region?: string | null): StackJurisdiction | null {
  const home = stackJurisdiction(env);
  const multiRegion = isMultiRegionEnv(env);
  const normalized = region === undefined || region === null || region === "" || region === "default" ? null : region;
  if (normalized !== null && !(STACK_JURISDICTIONS as readonly string[]).includes(normalized)) {
    throw new Error(`tenant region ${JSON.stringify(normalized)} is not one of ${STACK_JURISDICTIONS.join(", ")}`);
  }
  if (!multiRegion) {
    if (normalized !== null && normalized !== home) {
      throw new Error(home === null
        ? `tenant region ${normalized} is not allowed on a default stack`
        : `tenant region ${normalized} does not match stack jurisdiction ${home}`);
    }
    return home;
  }
  const allowed = allowedRegions(env)!;
  if (normalized === null) {
    if (region === "default") {
      if (!allowed.includes("default")) {
        throw new Error(`default tenant region is not in GONVEX_ALLOWED_REGIONS (${allowed.join(", ")})`);
      }
      return null;
    }
    if (allowed.includes("default")) return null;
    if (home !== null && allowed.includes(home)) return home;
    throw new Error(`tenant region is required on a multi-region stack without default (${allowed.join(", ")})`);
  }
  if (!allowed.includes(normalized as StackJurisdiction)) {
    throw new Error(`tenant region ${normalized} is not in GONVEX_ALLOWED_REGIONS (${allowed.join(", ")})`);
  }
  return normalized as StackJurisdiction;
}

/**
 * Selects the Durable Object namespace for a per-tenant binding (`TENANT` or `ACTION_HOST`) in `region`.
 * Fails closed on unknown or disallowed regions.
 */
export function objectNamespace<T extends Rpc.DurableObjectBranded | undefined = undefined>(
  env: ResidencyEnv,
  namespace: DurableObjectNamespace<T>,
  region?: string | null,
): DurableObjectNamespace<T> {
  const target = resolveTargetRegion(env, region);
  if (target === null) return namespace;
  // On a single-jurisdiction stack whose env already went through `residentEnv`, the namespace is already restricted.
  if (!isMultiRegionEnv(env) && (env as Record<PropertyKey, unknown>)[RESIDENT] === target) return namespace;
  return namespace.jurisdiction(target);
}

/** Selects the `TENANT` Durable Object namespace for `region` (`env.TENANT.jurisdiction(region)` or default). */
export function tenantNamespace<T extends Rpc.DurableObjectBranded | undefined = undefined>(
  env: { TENANT: DurableObjectNamespace<T> } & ResidencyEnv,
  region?: string | null,
): DurableObjectNamespace<T> {
  return objectNamespace(env, env.TENANT, region);
}

/**
 * Centralized Tenant DO stub lookup: selects the regional namespace (`region`) and applies best-effort
 * `{ locationHint }` when present. Fails closed on invalid/disallowed regions or conflicting location hints.
 */
export function tenantStub<T = unknown>(
  env: { TENANT: DurableObjectNamespace<any> } & ResidencyEnv,
  tenantId: string,
  placement?: TenantPlacement | null,
): T {
  const resolvedRegion = resolveTargetRegion(env, placement?.region);
  const hintCheck = validateLocationHint(placement?.locationHint, resolvedRegion);
  if ("error" in hintCheck) throw new Error(hintCheck.error);
  const ns = objectNamespace(env, env.TENANT, placement?.region);
  const hint = hintCheck.locationHint;
  const rawNs = ns as unknown as {
    getByName?: (name: string, options?: DurableObjectNamespaceGetDurableObjectOptions) => unknown;
    idFromName: (name: string) => DurableObjectId;
    get: (id: DurableObjectId, options?: DurableObjectNamespaceGetDurableObjectOptions) => unknown;
  };
  if (typeof rawNs.getByName === "function") {
    return (hint ? rawNs.getByName(tenantId, { locationHint: hint }) : rawNs.getByName(tenantId)) as T;
  }
  const id = rawNs.idFromName(tenantId);
  return (hint ? rawNs.get(id, { locationHint: hint }) : rawNs.get(id)) as T;
}

/** Regional R2 binding name for a jurisdiction (`FILES_EU`, `FILES_FEDRAMP`). */
export function regionalFilesBinding(region: StackJurisdiction): "FILES_EU" | "FILES_FEDRAMP" {
  return region === "eu" ? "FILES_EU" : "FILES_FEDRAMP";
}

/** Regional storage bucket var name for a jurisdiction (`GONVEX_STORAGE_BUCKET_EU`, `GONVEX_STORAGE_BUCKET_FEDRAMP`). */
export function regionalStorageBucketVar(region: StackJurisdiction): "GONVEX_STORAGE_BUCKET_EU" | "GONVEX_STORAGE_BUCKET_FEDRAMP" {
  return region === "eu" ? "GONVEX_STORAGE_BUCKET_EU" : "GONVEX_STORAGE_BUCKET_FEDRAMP";
}

/**
 * Selects the R2 files bucket binding for `region`.
 * - Single-jurisdiction / default stack: returns `env.FILES` (failing closed if `region` mismatches the stack).
 * - Multi-region stack: selects `FILES_EU` / `FILES_FEDRAMP` / `FILES` and fails closed (throws) if a tenant's
 *   region requires a regional bucket binding that is not bound.
 */
export function filesBucket(env: FilesBucketEnv, region?: string | null): R2Bucket | undefined {
  const target = resolveTargetRegion(env, region);
  if (!isMultiRegionEnv(env)) return env.FILES;
  if (target === null) return env.FILES;
  const binding = regionalFilesBinding(target);
  const bucket = env[binding];
  if (!bucket) {
    throw new Error(`regional files bucket binding ${binding} is not bound for region ${target}`);
  }
  return bucket;
}

/** Selects the configured R2 bucket name (`_gonvex_files.bucket`) for `region`. */
export function filesBucketName(env: FilesBucketEnv, region?: string | null): string {
  const target = resolveTargetRegion(env, region);
  const text = (value: unknown) => (typeof value === "string" ? value.trim() : "");
  if (!isMultiRegionEnv(env) || target === null) return text(env.GONVEX_STORAGE_BUCKET);
  return text(env[regionalStorageBucketVar(target)]);
}

/**
 * Resolves an R2 bucket from a recorded `_gonvex_files.bucket` name, preserving backward compatibility for rows
 * created before multi-region buckets or migrated across buckets. Falls back to `filesBucket(env, fallbackRegion)`
 * when `bucketName` is empty or does not match another configured bucket name.
 */
export function filesBucketByName(env: FilesBucketEnv, bucketName: string | undefined | null, fallbackRegion?: string | null): R2Bucket | undefined {
  const name = typeof bucketName === "string" ? bucketName.trim() : "";
  if (name && isMultiRegionEnv(env)) {
    const allowed = allowedRegions(env)!;
    const text = (value: unknown) => (typeof value === "string" ? value.trim() : "");
    for (let i = 0; i < STACK_JURISDICTIONS.length; i++) {
      const j = STACK_JURISDICTIONS[i]!;
      const configuredName = text(env[regionalStorageBucketVar(j)]);
      if (configuredName && name === configuredName) {
        if (!allowed.includes(j)) throw new Error(`files bucket ${name} belongs to disallowed region ${j}`);
        return filesBucket(env, j);
      }
    }
    const defaultName = text(env.GONVEX_STORAGE_BUCKET);
    if (defaultName && name === defaultName) {
      if (allowed.includes("default") || stackJurisdiction(env) !== null) return env.FILES;
      throw new Error(`files bucket ${name} is not allowed on this stack (${allowed.join(", ")})`);
    }
  }
  return filesBucket(env, fallbackRegion);
}

/** What `GET /_gonvex/residency` reports for one object, measured inside it. */
export interface ObjectResidency {
  id: string;
  jurisdiction: string | null;
  stackJurisdiction: string | null;
  allowedRegions?: readonly AllowedRegion[];
  /** From https://cloudflare.com/cdn-cgi/trace fetched by the object: where it runs at this moment. */
  colo: string | null;
  loc: string | null;
}

/** Fetched from inside an object (subrequest), so `colo` is the data centre the object runs in. */
export async function measureResidency(ctx: { id?: DurableObjectId }, env: unknown): Promise<ObjectResidency> {
  let colo: string | null = null;
  let loc: string | null = null;
  try {
    const trace = await (await fetch("https://cloudflare.com/cdn-cgi/trace", { signal: AbortSignal.timeout(5_000) })).text();
    colo = /^colo=(.+)$/m.exec(trace)?.[1] ?? null;
    loc = /^loc=(.+)$/m.exec(trace)?.[1] ?? null;
  } catch { /* evidence only */ }
  const allowed = allowedRegions(env);
  return {
    id: ctx.id?.toString() ?? "",
    jurisdiction: idJurisdiction(ctx.id) ?? null,
    stackJurisdiction: stackJurisdiction(env),
    ...(allowed !== null ? { allowedRegions: allowed } : {}),
    colo,
    loc,
  };
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Constructor = abstract new (...args: any[]) => object;

/**
 * The exported form of a Durable Object, WorkerEntrypoint or WorkflowEntrypoint class: it receives `residentEnv(env)`
 * and refuses an id outside the stack jurisdiction / allowed regions. Every object also answers `gonvexResidency()` (evidence).
 * The class keeps its name; statics are inherited.
 */
export function resident<C extends Constructor>(Base: C): C {
  // @ts-expect-error A mixin over an abstract constructor with any signature; the platform calls it (ctx, env, ...).
  class Resident extends Base {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    constructor(...args: any[]) {
      const [ctx, env, ...rest] = args;
      assertResidentObject(ctx, env);
      super(ctx, residentEnv(env), ...rest);
    }
    async gonvexResidency(): Promise<ObjectResidency> {
      const self = this as unknown as { ctx?: { id?: DurableObjectId }; env?: unknown };
      return measureResidency(self.ctx ?? {}, self.env);
    }
  }
  Object.defineProperty(Resident, "name", { value: Base.name });
  return Resident as unknown as C;
}

/** A default export (`fetch`, `queue`, `scheduled`, ...) whose handlers receive `residentEnv(env)`. */
export function residentHandler<H extends Record<string, unknown>>(handler: H): H {
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(handler)) {
    out[key] = typeof value === "function"
      ? (event: unknown, env: unknown, ...rest: unknown[]) => (value as (...a: unknown[]) => unknown).call(handler, event, residentEnv(env), ...rest)
      : value;
  }
  return out as H;
}
