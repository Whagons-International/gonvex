/**
 * Data residency and per-tenant placement in the control catalog: the hard region (`eu`, `fedramp`, or `null` for
 * default) and optional best-effort `location_hint` each tenant was created for.
 *
 * - Single-jurisdiction stack (`GONVEX_JURISDICTION` without `GONVEX_ALLOWED_REGIONS`): every object is placed in that
 *   jurisdiction; a region that differs from the stack's is refused (422).
 * - Multi-region shared stack (`GONVEX_ALLOWED_REGIONS`, e.g. `"default,eu"`): any region in the stack's allowed set
 *   is admitted; anything outside it is refused (422).
 * - `locationHint`: best-effort Cloudflare Durable Object placement hint (`wnam`, `enam`, `sam`, `weur`, `eeur`,
 *   `apac`, `oc`, `afr`, `me`). Validated for compatibility with any hard jurisdiction (`eu` -> `weur`/`eeur`,
 *   `fedramp` -> `wnam`/`enam`).
 *
 * See docs/cloudflare/data-residency.md.
 */
import type { Sql } from "../src/sql";
import {
  ALLOWED_REGION_VALUES,
  LOCATION_HINTS,
  STACK_JURISDICTIONS,
  allowedRegions,
  stackJurisdiction,
  validateLocationHint,
  type AllowedRegion,
  type LocationHint,
  type StackJurisdiction,
} from "../../kernel/assembly/residency";

export { ALLOWED_REGION_VALUES, LOCATION_HINTS, STACK_JURISDICTIONS, allowedRegions, validateLocationHint };
export type { AllowedRegion, LocationHint, StackJurisdiction };

/** Regions a tenant may be created for (the jurisdictions both Durable Objects and R2 support). */
export const TENANT_REGIONS = STACK_JURISDICTIONS;

export const REGION_SCHEMA = `
CREATE TABLE IF NOT EXISTS gonvex_cf_tenant_regions (
  project_id TEXT NOT NULL,
  tenant_id TEXT NOT NULL,
  region TEXT,
  location_hint TEXT,
  recorded_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER)),
  PRIMARY KEY (project_id, tenant_id)
) WITHOUT ROWID;
`;

/**
 * Installs `gonvex_cf_tenant_regions` and idempotently adds `location_hint` to pre-existing Control DOs.
 */
export function installRegionSchema(sql: Sql): void {
  sql.script(REGION_SCHEMA);
  const columns = sql.all<{ name: string }>("PRAGMA table_info(gonvex_cf_tenant_regions)");
  if (!columns.some((col) => col.name === "location_hint")) {
    sql.run("ALTER TABLE gonvex_cf_tenant_regions ADD COLUMN location_hint TEXT");
  }
}

export interface RecordedPlacement {
  region: string | null;
  locationHint: string | null;
}

/** The stack's home jurisdiction from the Worker's vars (`null`: none). An unknown value throws (fail closed). */
export function stackRegion(env: { GONVEX_JURISDICTION?: unknown }): string | null {
  return stackJurisdiction(env);
}

/**
 * The region a new tenant gets, or an error message.
 * - Single-jurisdiction / default stack (`allowed` absent): `requested` absent inherits `stack`; any other region is refused.
 * - Multi-region stack (`allowed` set): accepts any region in `allowed` (`"default"` maps to `null`), refuses anything else.
 */
export function admitRegion(
  stack: string | null,
  requested: unknown,
  allowed?: readonly AllowedRegion[] | null,
): { region: StackJurisdiction | null } | { error: string } {
  if (allowed && allowed.length > 0) {
    if (requested === undefined || requested === null || requested === "") {
      if (stack !== null && allowed.includes(stack as AllowedRegion)) return { region: stack as StackJurisdiction };
      if (allowed.includes("default")) return { region: null };
      return { error: `region is required on this stack (allowed: ${allowed.join(", ")})` };
    }
    if (typeof requested !== "string") {
      return { error: `region must be one of ${allowed.join(", ")}` };
    }
    if (requested === "default") {
      if (allowed.includes("default")) return { region: null };
      return { error: `region default is not in this stack's allowed regions (${allowed.join(", ")})` };
    }
    if (!(TENANT_REGIONS as readonly string[]).includes(requested)) {
      return { error: `region must be one of ${TENANT_REGIONS.join(", ")}` };
    }
    if (!allowed.includes(requested as AllowedRegion)) {
      return { error: `region ${requested} is not in this stack's allowed regions (${allowed.join(", ")})` };
    }
    return { region: requested as StackJurisdiction };
  }
  if (requested === undefined || requested === null || requested === "") return { region: stack as StackJurisdiction | null };
  if (typeof requested !== "string" || !(TENANT_REGIONS as readonly string[]).includes(requested)) {
    return { error: `region must be one of ${TENANT_REGIONS.join(", ")}` };
  }
  if (requested !== stack) {
    return {
      error: stack === null
        ? `region ${requested} needs a stack deployed with GONVEX_JURISDICTION=${requested}; this stack places objects without a jurisdiction`
        : `this stack keeps data in ${stack}; a ${requested} tenant needs a stack deployed with GONVEX_JURISDICTION=${requested}`,
    };
  }
  return { region: requested as StackJurisdiction };
}

/** Validates both `region` and `locationHint` together (fail closed on invalid or conflicting values). */
export function admitPlacement(
  stack: string | null,
  requestedRegion: unknown,
  requestedLocationHint: unknown,
  allowed?: readonly AllowedRegion[] | null,
): { region: StackJurisdiction | null; locationHint: LocationHint | null } | { error: string } {
  const admitted = admitRegion(stack, requestedRegion, allowed);
  if ("error" in admitted) return admitted;
  const hint = validateLocationHint(requestedLocationHint, admitted.region);
  if ("error" in hint) return hint;
  return { region: admitted.region, locationHint: hint.locationHint };
}

export function recordPlacement(
  sql: Sql,
  projectId: string,
  tenantId: string,
  region: string | null,
  locationHint: string | null = null,
): void {
  sql.run(
    `INSERT INTO gonvex_cf_tenant_regions(project_id,tenant_id,region,location_hint) VALUES($1,$2,$3,$4)
     ON CONFLICT(project_id,tenant_id) DO NOTHING`,
    projectId,
    tenantId,
    region,
    locationHint,
  );
}

export function recordRegion(sql: Sql, projectId: string, tenantId: string, region: string | null): void {
  recordPlacement(sql, projectId, tenantId, region, null);
}

export function deletePlacement(sql: Sql, projectId: string, tenantId: string): void {
  try {
    sql.run("DELETE FROM gonvex_cf_tenant_regions WHERE project_id=$1 AND tenant_id=$2", projectId, tenantId);
  } catch (error) {
    if (!String((error as Error)?.message ?? error).includes("no such table")) throw error;
  }
}

export function deleteProjectPlacements(sql: Sql, projectId: string): void {
  try {
    sql.run("DELETE FROM gonvex_cf_tenant_regions WHERE project_id=$1", projectId);
  } catch (error) {
    if (!String((error as Error)?.message ?? error).includes("no such table")) throw error;
  }
}

/** Recorded placements of a project's tenants (or every project's when `projectId` is empty). */
export function placementsOf(sql: Sql, projectId: string): Map<string, RecordedPlacement> {
  const rows = sql.all<{ project_id: string; tenant_id: string; region: string | null; location_hint: string | null }>(
    "SELECT project_id,tenant_id,region,location_hint FROM gonvex_cf_tenant_regions WHERE ($1='' OR project_id=$1)",
    projectId,
  );
  return new Map(rows.map((r) => [`${r.project_id}\u0000${r.tenant_id}`, { region: r.region, locationHint: r.location_hint ?? null }]));
}

/** Recorded regions of a project's tenants (or every project's when `projectId` is empty). */
export function regionsOf(sql: Sql, projectId: string): Map<string, string | null> {
  const rows = sql.all<{ project_id: string; tenant_id: string; region: string | null }>(
    "SELECT project_id,tenant_id,region FROM gonvex_cf_tenant_regions WHERE ($1='' OR project_id=$1)",
    projectId,
  );
  return new Map(rows.map((r) => [`${r.project_id}\u0000${r.tenant_id}`, r.region]));
}

/** Point lookup of one tenant's recorded placement (falls back to stack jurisdiction if unrecorded). */
export function placementOfTenant(sql: Sql, stack: string | null, projectId: string, tenantId: string): RecordedPlacement {
  const row = sql.get<{ region: string | null; location_hint: string | null }>(
    "SELECT region,location_hint FROM gonvex_cf_tenant_regions WHERE project_id=$1 AND tenant_id=$2",
    projectId,
    tenantId,
  );
  if (!row) return { region: stack, locationHint: null };
  return { region: row.region, locationHint: row.location_hint ?? null };
}

/** Lookup by `tenantId` (with optional `projectId` for PK access). */
export function placementByTenantId(sql: Sql, stack: string | null, tenantId: string, projectId?: string): RecordedPlacement {
  if (projectId) return placementOfTenant(sql, stack, projectId, tenantId);
  const row = sql.get<{ region: string | null; location_hint: string | null }>(
    "SELECT region,location_hint FROM gonvex_cf_tenant_regions WHERE tenant_id=$1 LIMIT 1",
    tenantId,
  );
  if (!row) return { region: stack, locationHint: null };
  return { region: row.region, locationHint: row.location_hint ?? null };
}

export function tenantPlacementFromMap(
  placements: Map<string, RecordedPlacement>,
  stack: string | null,
  projectId: string,
  tenantId: string,
): RecordedPlacement {
  const key = `${projectId}\u0000${tenantId}`;
  return placements.has(key) ? placements.get(key)! : { region: stack, locationHint: null };
}

/**
 * The region a tenant's data is in: the recorded one, else the stack's (a tenant created before regions were recorded
 * lives in this stack's objects, which are all in the stack's jurisdiction).
 */
export function tenantRegion(regions: Map<string, string | null>, stack: string | null, projectId: string, tenantId: string): string | null {
  const key = `${projectId}\u0000${tenantId}`;
  return regions.has(key) ? regions.get(key)! : stack;
}
