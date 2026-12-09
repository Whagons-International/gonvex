// Operator trigger routes and Tenant DO table-spec discovery for R2 WLP1 checkpoints (Phase 3).
//
// Operator routes (authenticated via `GONVEX_ADMIN_KEY`, 404 without it — matches `backups.ts`):
//   POST /_gonvex/checkpoints/compact   body `{ tenantId, force?, pageRows?, minSeqDelta?, retainCheckpoints?, tables? }`
//   GET  /_gonvex/checkpoints/status    query `?tenant=<tenantId>`

import type { PageCol, ColumnKind } from "../codec/index";
import { sha256Hex } from "../capture/digest";
import {
  isValidTenantSegment,
  type CheckpointScope,
  type CheckpointState,
  type CheckpointTableSpec,
  type CompactResult,
} from "../checkpoint/index";
import { replicaModule } from "../delivery/definition";
import type { StorageSession } from "../storage/index";
import type { TenantSession } from "../session/ports";
import { AclRow, memberVisibility, type MemberVisibility } from "../visibility/class";
import type { JsonObject, JsonValue } from "../visibility/json";
import { requiredIndexes, roleOnlyValue, type VisibilityPlan } from "../visibility/plan";
import { resolveMemberSql, resolveWithParents } from "../visibility/principal";
import type { VisibilityRegistry } from "../visibility/tenant";
import { handleCheckpointEdgeRequest, type EdgeCheckpointEnv } from "./checkpoints-edge";
import { isMultiRegionEnv, tenantStub, type ResidencyEnv, type TenantPlacement } from "./residency";

export { handleCheckpointEdgeRequest, type EdgeCheckpointEnv };

export const DEFAULT_CHECKPOINTS_INTERVAL_MS = 5 * 60 * 1000;
export const MIN_CHECKPOINTS_INTERVAL_MS = 1_000;
export const DEFAULT_CHECKPOINTS_MIN_SEQ_DELTA = 1;
export const CHECKPOINT_ALARM_KEY = "dod/checkpoint-alarm-at";

export interface CheckpointsEnv extends EdgeCheckpointEnv, ResidencyEnv {
  /** Opt-in flag ("1") enabling periodic Tenant DO checkpoint compaction alarms. */
  GONVEX_CHECKPOINTS_ENABLED?: string;
  /** Optional alarm compaction interval in ms (default 300_000, min 1_000). */
  GONVEX_CHECKPOINTS_INTERVAL_MS?: string;
  /** Optional minimum tx-seq delta before alarm compaction runs (default 1). */
  GONVEX_CHECKPOINTS_MIN_SEQ_DELTA?: string;
  /** Admin bearer key gating `/_gonvex/checkpoints/*` operator endpoints. */
  GONVEX_ADMIN_KEY?: string;
  CONTROL?: DurableObjectNamespace;
  TENANT?: DurableObjectNamespace;
}

export interface TenantCompactOptions {
  readonly force?: boolean;
  readonly pageRows?: number;
  readonly minSeqDelta?: number;
  readonly retainCheckpoints?: number;
  readonly tables?: readonly CheckpointTableSpec[];
  readonly nowMs?: number;
  /** Compact class-scoped (`class-<hash>`) checkpoint partitions for active non-admin visibility classes (default true when manifest has restricted plans). */
  readonly compactClasses?: boolean;
}

export interface TenantCompactReport extends CompactResult {
  readonly rowsWritten: number;
  readonly tablesCompacted: number;
}

export interface TenantCheckpointStatus {
  readonly enabled: boolean;
  readonly bucketBound: boolean;
  readonly state: CheckpointState;
}

export interface CheckpointTenantPort {
  operatorCompactCheckpoints(options?: TenantCompactOptions): Promise<TenantCompactReport>;
  operatorCheckpointStatus(): Promise<TenantCheckpointStatus>;
}

export function checkpointIntervalMs(env: CheckpointsEnv): number {
  const raw = env.GONVEX_CHECKPOINTS_INTERVAL_MS?.trim();
  if (!raw) return DEFAULT_CHECKPOINTS_INTERVAL_MS;
  const n = Number(raw);
  if (!Number.isFinite(n)) return DEFAULT_CHECKPOINTS_INTERVAL_MS;
  return Math.max(MIN_CHECKPOINTS_INTERVAL_MS, Math.trunc(n));
}

export function checkpointMinSeqDelta(env: CheckpointsEnv): number {
  const raw = env.GONVEX_CHECKPOINTS_MIN_SEQ_DELTA?.trim();
  if (!raw) return DEFAULT_CHECKPOINTS_MIN_SEQ_DELTA;
  const n = Number(raw);
  if (!Number.isFinite(n) || n < 1) return DEFAULT_CHECKPOINTS_MIN_SEQ_DELTA;
  return Math.trunc(n);
}

function sameText(left: string, right: string): boolean {
  const a = new TextEncoder().encode(left);
  const b = new TextEncoder().encode(right);
  return a.byteLength === b.byteLength && crypto.subtle.timingSafeEqual(a, b);
}

async function resolveCheckpointPlacement(
  env: CheckpointsEnv,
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
    const found = (await control.operatorBackupTenants()).find((t) => t.tenantId === tenantId);
    if (found) return { region: found.region ?? null, locationHint: found.locationHint ?? null };
  }
  return undefined;
}

const tenantStubFor = (env: CheckpointsEnv, tenantId: string, placement?: TenantPlacement): CheckpointTenantPort =>
  tenantStub<CheckpointTenantPort>(env as { TENANT: DurableObjectNamespace } & ResidencyEnv, tenantId, placement);

const noStoreJson = (body: unknown, status = 200) =>
  Response.json(body, { status, headers: { "cache-control": "no-store" } });

/**
 * Handles operator checkpoint routes `/_gonvex/checkpoints/compact` and `/_gonvex/checkpoints/status`.
 * Returns `null` for any other path. Fails closed with 404 when `GONVEX_ADMIN_KEY` is absent or wrong.
 */
export async function handleCheckpointAdminRequest(
  request: Request,
  env: CheckpointsEnv,
): Promise<Response | null> {
  const url = new URL(request.url);
  if (url.pathname !== "/_gonvex/checkpoints/compact" && url.pathname !== "/_gonvex/checkpoints/status") {
    return null;
  }
  if (!env.GONVEX_ADMIN_KEY || !sameText(request.headers.get("authorization") ?? "", `Bearer ${env.GONVEX_ADMIN_KEY}`)) {
    return new Response(null, { status: 404 });
  }
  if (!env.TENANT) return noStoreJson({ error: "TENANT binding is unavailable" }, 503);

  if (url.pathname === "/_gonvex/checkpoints/status") {
    if (request.method !== "GET") return new Response(null, { status: 405, headers: { allow: "GET" } });
    const tenantId = (url.searchParams.get("tenant") ?? "").trim();
    if (!isValidTenantSegment(tenantId)) return noStoreJson({ error: "valid tenant query parameter is required" }, 400);
    const explicitRegion = url.searchParams.get("region") ?? undefined;
    const explicitHint = url.searchParams.get("locationHint") ?? undefined;
    let stub: CheckpointTenantPort;
    try {
      const placement = await resolveCheckpointPlacement(env, tenantId, {
        ...(explicitRegion !== undefined ? { region: explicitRegion } : {}),
        ...(explicitHint !== undefined ? { locationHint: explicitHint } : {}),
      });
      stub = tenantStubFor(env, tenantId, placement);
    } catch (error) {
      return noStoreJson({ error: (error as Error).message }, 400);
    }
    return noStoreJson(await stub.operatorCheckpointStatus());
  }

  if (request.method !== "POST") return new Response(null, { status: 405, headers: { allow: "POST" } });
  if (!env.CHECKPOINTS) return noStoreJson({ error: "no CHECKPOINTS bucket is bound" }, 503);

  const body = await request.json<Record<string, unknown>>().catch(() => null);
  if (body === null || typeof body !== "object" || Array.isArray(body)) {
    return noStoreJson({ error: "JSON request body is required" }, 400);
  }
  const tenantId = typeof body.tenantId === "string" ? body.tenantId.trim() : "";
  if (!isValidTenantSegment(tenantId)) {
    return noStoreJson({ error: "valid tenantId is required" }, 400);
  }

  const opts: {
    force?: boolean;
    pageRows?: number;
    minSeqDelta?: number;
    retainCheckpoints?: number;
    tables?: readonly CheckpointTableSpec[];
    compactClasses?: boolean;
  } = {};
  if (typeof body.force === "boolean") opts.force = body.force;
  if (typeof body.compactClasses === "boolean") opts.compactClasses = body.compactClasses;
  if (typeof body.pageRows === "number" && Number.isInteger(body.pageRows) && body.pageRows >= 1 && body.pageRows <= 1024) {
    opts.pageRows = body.pageRows;
  }
  if (typeof body.minSeqDelta === "number" && Number.isInteger(body.minSeqDelta) && body.minSeqDelta >= 0) {
    opts.minSeqDelta = body.minSeqDelta;
  }
  if (typeof body.retainCheckpoints === "number" && Number.isInteger(body.retainCheckpoints) && body.retainCheckpoints >= 0) {
    opts.retainCheckpoints = body.retainCheckpoints;
  }
  if (Array.isArray(body.tables) && body.tables.length > 0) {
    opts.tables = body.tables as CheckpointTableSpec[];
  }

  const explicitRegion = typeof body.region === "string" ? body.region : undefined;
  const explicitHint = typeof body.locationHint === "string" ? body.locationHint : undefined;
  let stub: CheckpointTenantPort;
  try {
    const placement = await resolveCheckpointPlacement(env, tenantId, {
      ...(explicitRegion !== undefined ? { region: explicitRegion } : {}),
      ...(explicitHint !== undefined ? { locationHint: explicitHint } : {}),
    });
    stub = tenantStubFor(env, tenantId, placement);
  } catch (error) {
    return noStoreJson({ error: (error as Error).message }, 400);
  }
  const report = await stub.operatorCompactCheckpoints(opts);
  return noStoreJson(report);
}

function sqlColumnKind(sqlType: string): ColumnKind {
  const upper = sqlType.trim().toUpperCase();
  if (upper.includes("BOOL")) return "b";
  if (upper.includes("INT")) return "t"; // Safe for both small ints (delta-encoded D8/D16/D32) and 64-bit ms timestamps
  if (upper.includes("REAL") || upper.includes("FLOA") || upper.includes("DOUB") || upper.includes("NUM")) return "f";
  if (upper.includes("CHAR") || upper.includes("CLOB") || upper.includes("TEXT")) return "j";
  return "j";
}

function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

interface TableSchemaColumn {
  readonly name: string;
  readonly type: string;
}

interface DiscoveredTable {
  readonly name: string;
  readonly withoutRowid: boolean;
  readonly columns: TableSchemaColumn[];
}

export interface DiscoveredCheckpointTable extends CheckpointTableSpec {
  /** Column names matching indices `[2, 3, ...]` of raw rows returned by `selectColumnsSql` (after `rid, ver`). */
  readonly columnNames: readonly string[];
  readonly hasRid: boolean;
}

export interface DiscoveredCheckpointTables {
  readonly tables: DiscoveredCheckpointTable[];
  /** Restricted tables eligible for class-scoped (`class-<hash>`) compaction. */
  readonly restrictedTables: DiscoveredCheckpointTable[];
  readonly hasVisibilityPlans: boolean;
  readonly rowsRead: number;
}

/** True ONLY when the compiled `VisibilityPlan` explicitly marks the table public (`where.operator === "public"`). */
export function isPublicVisibilityPlan(plan: VisibilityPlan | undefined): boolean {
  return plan !== undefined && plan.predicate.operator === "public";
}

/**
 * Classifies one table's checkpoint partition scope from its `VisibilityPlan`.
 * Strictly fail-closed: only `where.operator === "public"` enters `"public"`;
 * all other tables enter `"admin"` (or are omitted when admin itself is restricted).
 */
export function classifyCheckpointTableScope(plan: VisibilityPlan | undefined): "public" | "admin" {
  return isPublicVisibilityPlan(plan) ? "public" : "admin";
}

/**
 * Discovers replicated table specs for `CheckpointCompactor` in a SINGLE SQL query
 * (using `pragma_table_info` table-valued join — 0 `sql-in-loop` N+1 queries).
 *
 * When the active module manifest declares `VisibilityPlan`s:
 *   - `where.operator === "public"` tables are classified into `scope: "public"` (safe for every admitted member).
 *   - Non-public tables where admin has unrestricted access (`roleOnlyValue(predicate, "admin") === true`)
 *     are placed in `scope: "admin"`.
 *   - All non-public tables are returned in `restrictedTables` so class-partition compaction can emit
 *     pre-filtered `scope: "class-<hash>"` partitions for active non-admin visibility classes.
 *   - Tables absent from `manifest.visibility` are skipped (fail-closed).
 */
export function discoverCheckpointTables(
  sql: SqlStorage,
  manifest?: Record<string, unknown> | null,
): DiscoveredCheckpointTables {
  const replicatedFilter = new Map<string, Set<string> | null>();
  const visibilityPlans = new Map<string, VisibilityPlan>();
  if (manifest) {
    const mod = replicaModule("", manifest);
    for (const [tableName, plan] of mod.visibility) {
      visibilityPlans.set(tableName, plan);
    }
    for (const fn of mod.functions.values()) {
      const def = fn.replica;
      if (!def || !def.table) continue;
      if (def.columns.length === 0) {
        replicatedFilter.set(def.table, null); // null = all columns
      } else {
        const existing = replicatedFilter.get(def.table);
        if (existing === null) continue;
        const set = existing ?? new Set<string>();
        for (let i = 0; i < def.columns.length; i++) set.add(def.columns[i]!);
        replicatedFilter.set(def.table, set);
      }
    }
  }

  const cursor = sql.exec(
    `SELECT m.name AS tbl_name, m.sql AS tbl_sql, p.name AS col_name, p.type AS col_type
     FROM sqlite_schema AS m
     JOIN pragma_table_info(m.name) AS p
     WHERE m.type = 'table'
       AND m.sql NOT LIKE 'CREATE VIRTUAL TABLE%'
       AND m.name NOT LIKE '\\_cf\\_%' ESCAPE '\\'
       AND m.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'
       AND m.name NOT LIKE '\\_gonvex\\_%' ESCAPE '\\'
       AND m.name NOT LIKE 'gonvex\\_%' ESCAPE '\\'
       AND m.name NOT LIKE '%\\_fts%' ESCAPE '\\'
     ORDER BY m.name, p.cid`,
  );

  const byTable = new Map<string, DiscoveredTable>();
  const orderedNames: string[] = [];
  const iter = cursor.raw<[string, string | null, string, string | null]>();
  for (;;) {
    const next = iter.next();
    if (next.done) break;
    const tblName = next.value[0];
    const tblSql = next.value[1] ?? "";
    const colName = next.value[2];
    const colType = next.value[3] ?? "";

    let entry = byTable.get(tblName);
    if (entry === undefined) {
      entry = {
        name: tblName,
        withoutRowid: /WITHOUT\s+ROWID/i.test(tblSql),
        columns: [],
      };
      byTable.set(tblName, entry);
      orderedNames.push(tblName);
    }
    entry.columns.push({ name: colName, type: colType });
  }

  const useManifestFilter = replicatedFilter.size > 0;
  const hasVisibilityPlans = visibilityPlans.size > 0;
  const specs: DiscoveredCheckpointTable[] = [];
  const restrictedTables: DiscoveredCheckpointTable[] = [];
  let tblIndex = 0;

  for (let i = 0; i < orderedNames.length; i++) {
    const tblName = orderedNames[i]!;
    if (useManifestFilter && !replicatedFilter.has(tblName)) continue;
    const plan = visibilityPlans.get(tblName);
    if (hasVisibilityPlans && plan === undefined) continue; // Fail-closed: never compact unexposed tables
    const entry = byTable.get(tblName)!;

    let hasRid = false;
    let hasVer = false;
    for (let c = 0; c < entry.columns.length; c++) {
      const cname = entry.columns[c]!.name;
      if (cname === "rid") hasRid = true;
      else if (cname === "ver") hasVer = true;
    }
    // `compactor.ts` requires integer `rid` (column 0) and `ORDER BY rid`; WITHOUT ROWID tables without `rid` are skipped.
    if (!hasRid && entry.withoutRowid) continue;

    const allowedCols = useManifestFilter ? replicatedFilter.get(tblName) ?? null : null;
    const selectParts: string[] = [
      hasRid ? '"rid"' : 'rowid AS rid',
      hasVer ? '"ver"' : '1 AS ver',
    ];
    const cols: PageCol[] = [];
    const columnNames: string[] = [];
    let colId = 1;
    for (let c = 0; c < entry.columns.length; c++) {
      const col = entry.columns[c]!;
      if (col.name === "rid" || col.name === "ver") continue;
      if (allowedCols !== null && !allowedCols.has(col.name)) continue;
      selectParts.push(quoteIdent(col.name));
      cols.push({ id: colId++, k: sqlColumnKind(col.type) });
      columnNames.push(col.name);
    }
    if (cols.length === 0) continue;

    const tbl = tblIndex++;
    const baseSpec: DiscoveredCheckpointTable = {
      tbl,
      tableName: tblName,
      selectColumnsSql: selectParts.join(", "),
      cols,
      columnNames,
      hasRid,
    };

    if (!hasVisibilityPlans) {
      specs.push(baseSpec);
      continue;
    }

    if (isPublicVisibilityPlan(plan)) {
      specs.push({ ...baseSpec, scope: "public" });
    } else {
      restrictedTables.push(baseSpec);
      // Include in the admin partition only when admin has unrestricted visibility (fail-closed otherwise).
      if (plan !== undefined && roleOnlyValue(plan.predicate, "admin") === true) {
        specs.push({ ...baseSpec, scope: "admin" });
      }
    }
  }

  return { tables: specs, restrictedTables, hasVisibilityPlans, rowsRead: cursor.rowsRead };
}

export interface CheckpointVisibilityAssignment {
  readonly visibilityClass: CheckpointScope;
  readonly isAdmin: boolean;
}

function resolvePlanForCheckpoint(
  db: StorageSession,
  session: TenantSession,
  plan: VisibilityPlan,
  plans: ReadonlyMap<string, VisibilityPlan>,
  registry: VisibilityRegistry,
) {
  if (plan.version === 2 && requiredIndexes(plans, plan).length > 0) {
    const acl = registry.acl.ensure(db, plans, [plan]);
    return resolveWithParents(db, session, plan, 0, plans, acl);
  }
  return resolveMemberSql(db, session, plan, 0);
}

/**
 * Computes the authoritative checkpoint `visibilityClass` and `isAdmin` claims for an admitted member
 * from the tenant's live `VisibilityPlan`s and compiled `VisibilityClass`es.
 *
 * - Unrestricted across every restricted plan -> `{ visibilityClass: "admin", isAdmin: true }`.
 * - Non-admin with compiled class-shareable restricted plans (`!hasMemberAtoms`) ->
 *   `{ visibilityClass: "class-<16-hex>", isAdmin: false }` (shared by every member in the same class).
 * - Non-admin whose restricted plans all require per-member atoms or fallback ->
 *   `{ visibilityClass: "public", isAdmin: false }` (can read only the `"public"` partition).
 */
export function computeMemberCheckpointVisibilityClass(
  db: StorageSession,
  manifest: Record<string, unknown> | null,
  session: TenantSession,
  registry: VisibilityRegistry,
  tenantScope: string,
): CheckpointVisibilityAssignment {
  const roleIsAdmin = session.member.role === "admin" || session.member.role === "owner";
  if (!manifest) {
    return { visibilityClass: roleIsAdmin ? "admin" : "public", isAdmin: roleIsAdmin };
  }
  const mod = replicaModule(session.identity.projectId, manifest);
  if (mod.visibility.size === 0) {
    return { visibilityClass: roleIsAdmin ? "admin" : "public", isAdmin: roleIsAdmin };
  }

  const restrictedNames: string[] = [];
  const adminPartitionNames: string[] = [];
  for (const [tableName, plan] of mod.visibility) {
    if (!isPublicVisibilityPlan(plan)) {
      restrictedNames.push(tableName);
      if (roleOnlyValue(plan.predicate, "admin") === true) {
        adminPartitionNames.push(tableName);
      }
    }
  }
  restrictedNames.sort();

  if (restrictedNames.length === 0) {
    return { visibilityClass: roleIsAdmin ? "admin" : "public", isAdmin: roleIsAdmin };
  }

  // Admin partition ONLY contains tables where `roleOnlyValue(plan, "admin") === true`.
  // Any member whose role is unrestricted across every admin-partition table receives the `"admin"` scope.
  if (adminPartitionNames.length > 0) {
    let unrestrictedForAdminPartition = true;
    for (let i = 0; i < adminPartitionNames.length; i++) {
      const plan = mod.visibility.get(adminPartitionNames[i]!)!;
      if (roleOnlyValue(plan.predicate, session.member.role) !== true) {
        unrestrictedForAdminPartition = false;
        break;
      }
    }
    if (unrestrictedForAdminPartition) {
      return { visibilityClass: "admin", isAdmin: true };
    }
  }

  const classPairs: string[] = [];
  const handles: MemberVisibility[] = [];
  try {
    for (let i = 0; i < restrictedNames.length; i++) {
      const tableName = restrictedNames[i]!;
      const plan = mod.visibility.get(tableName)!;
      if (plan.version !== 2) continue;
      const resolved = resolvePlanForCheckpoint(db, session, plan, mod.visibility, registry);
      const handle = memberVisibility(plan, resolved, tenantScope);
      if (handle.kind !== "compiled") continue;
      handles.push(handle.member);
      if (handle.member.hasMemberAtoms) continue;
      classPairs.push(`${tableName}:${handle.member.klass.stableId}`);
    }
  } catch {
    return { visibilityClass: "public", isAdmin: false };
  } finally {
    for (let i = 0; i < handles.length; i++) handles[i]!.release();
  }

  if (classPairs.length === 0) {
    return { visibilityClass: "public", isAdmin: false };
  }
  const hash = sha256Hex(classPairs.join("|")).slice(0, 16);
  return { visibilityClass: `class-${hash}`, isAdmin: false };
}

function rawRowToObject(spec: DiscoveredCheckpointTable, row: readonly SqlStorageValue[]): JsonObject {
  const obj: JsonObject = {};
  if (spec.hasRid) obj.rid = row[0] as JsonValue;
  for (let i = 0; i < spec.columnNames.length; i++) {
    const v = row[i + 2];
    obj[spec.columnNames[i]!] = (v === undefined ? null : v) as JsonValue;
  }
  return obj;
}

/**
 * Builds pre-filtered `class-<hash>` `CheckpointTableSpec`s for a set of active non-admin member
 * sessions. Deduplicates members sharing the same compiled visibility class so each distinct class
 * is compacted at most ONCE regardless of how many members belong to it.
 */
export function buildClassCheckpointSpecs(
  db: StorageSession,
  manifest: Record<string, unknown>,
  restrictedTables: readonly DiscoveredCheckpointTable[],
  memberSessions: readonly TenantSession[],
  registry: VisibilityRegistry,
  tenantScope: string,
): { readonly specs: CheckpointTableSpec[]; readonly release: () => void } {
  const handlesToRelease: MemberVisibility[] = [];
  const release = () => {
    for (let i = 0; i < handlesToRelease.length; i++) handlesToRelease[i]!.release();
    handlesToRelease.length = 0;
  };

  if (restrictedTables.length === 0 || memberSessions.length === 0) {
    return { specs: [], release };
  }

  const mod = replicaModule("", manifest);
  const restrictedPlanNames: string[] = [];
  const adminPartitionNames: string[] = [];
  for (const [tableName, plan] of mod.visibility) {
    if (!isPublicVisibilityPlan(plan)) {
      restrictedPlanNames.push(tableName);
      if (roleOnlyValue(plan.predicate, "admin") === true) {
        adminPartitionNames.push(tableName);
      }
    }
  }
  restrictedPlanNames.sort();

  const seenClasses = new Set<string>();
  const specs: CheckpointTableSpec[] = [];

  for (let m = 0; m < memberSessions.length; m++) {
    const session = memberSessions[m]!;
    if (session.anonymous) continue;

    // Skip members covered by the "admin" partition (unrestricted on every admin-partition table).
    if (adminPartitionNames.length > 0) {
      let unrestricted = true;
      for (let i = 0; i < adminPartitionNames.length; i++) {
        const plan = mod.visibility.get(adminPartitionNames[i]!)!;
        if (roleOnlyValue(plan.predicate, session.member.role) !== true) {
          unrestricted = false;
          break;
        }
      }
      if (unrestricted) continue;
    }

    const compiledByTable = new Map<string, MemberVisibility>();
    const classPairs: string[] = [];
    const memberHandles: MemberVisibility[] = [];
    let failed = false;

    for (let i = 0; i < restrictedPlanNames.length; i++) {
      const tableName = restrictedPlanNames[i]!;
      const plan = mod.visibility.get(tableName)!;
      if (plan.version !== 2) continue;
      try {
        const resolved = resolvePlanForCheckpoint(db, session, plan, mod.visibility, registry);
        const handle = memberVisibility(plan, resolved, tenantScope);
        if (handle.kind !== "compiled") continue;
        memberHandles.push(handle.member);
        if (handle.member.hasMemberAtoms) continue;
        classPairs.push(`${tableName}:${handle.member.klass.stableId}`);
        compiledByTable.set(tableName, handle.member);
      } catch {
        failed = true;
        break;
      }
    }

    if (failed || classPairs.length === 0) {
      for (let h = 0; h < memberHandles.length; h++) memberHandles[h]!.release();
      continue;
    }

    const classScope: CheckpointScope = `class-${sha256Hex(classPairs.join("|")).slice(0, 16)}`;
    if (seenClasses.has(classScope)) {
      for (let h = 0; h < memberHandles.length; h++) memberHandles[h]!.release();
      continue;
    }
    seenClasses.add(classScope);
    for (let h = 0; h < memberHandles.length; h++) handlesToRelease.push(memberHandles[h]!);

    for (let t = 0; t < restrictedTables.length; t++) {
      const tableSpec = restrictedTables[t]!;
      const memberVis = compiledByTable.get(tableSpec.tableName);
      if (memberVis === undefined) continue;
      const klass = memberVis.klass;
      const planColumns = klass.plan.columns;
      specs.push({
        tbl: tableSpec.tbl,
        tableName: tableSpec.tableName,
        selectColumnsSql: tableSpec.selectColumnsSql,
        cols: tableSpec.cols,
        scope: classScope,
        filterRow: (row) => {
          const obj = rawRowToObject(tableSpec, row);
          const decoded = AclRow.fromValue(obj, planColumns);
          if (!decoded.object) return false;
          decoded.resolveTokens(klass.scope);
          return klass.visibleDefault(decoded);
        },
      });
    }
  }

  return { specs, release };
}
