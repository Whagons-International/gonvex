// Live commit WLP1 fan-out builder for AssemblyTenant (DOD Phase 2b).
// Bridges committed `_gonvex_tx_changes` + active `ReplicaDeliveryEngine` connections
// into hoisted O(tables) `FanoutTableSpec` + `Wlp1Subscriber[]` inputs for `buildWlp1DeliveryBatches`,
// enforcing each table's `VisibilityPlan` per visibility class with zero per-member SQL.

import type { ColumnKind, PageCol } from "../codec/index";
import { replicaModule } from "../delivery/definition";
import type { PackedConnectionSnapshot } from "../delivery/engine";
import type { Subscription } from "../delivery/subscription";
import type { Wlp1Subscriber } from "../delivery/wlp1-delivery";
import { defaultTxTableId, type FanoutTableSpec, type TxChange } from "../tx-log/index";
import type { JsonObject, JsonValue } from "../visibility/json";
import { rowMatches } from "../visibility/mask";
import { activeSets, inheritedTables, roleOnlyValue, type VisibilityPlan } from "../visibility/plan";
import type { ResolvedVisibility } from "../visibility/resolved";
import { isPublicVisibilityPlan } from "./checkpoints";

export interface LiveTableMeta {
  readonly tbl: number;
  readonly tableName: string;
  readonly selectColumnsSql: string;
  readonly ridColumnSql: string;
  readonly cols: readonly PageCol[];
  readonly columnNames: readonly string[];
  readonly hasRid: boolean;
  readonly plan: VisibilityPlan | undefined;
}

export interface LiveTableCatalog {
  readonly tablesById: ReadonlyMap<number, LiveTableMeta>;
  readonly hasVisibilityPlans: boolean;
}

function sqlColumnKind(sqlType: string): ColumnKind {
  const upper = sqlType.trim().toUpperCase();
  if (upper.includes("BOOL")) return "b";
  if (upper.includes("INT")) return "t";
  if (upper.includes("REAL") || upper.includes("FLOA") || upper.includes("DOUB") || upper.includes("NUM")) return "f";
  return "j";
}

function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/**
 * Discovers live WLP1 fan-out table specs in a SINGLE SQL query (`pragma_table_info` join).
 * Table IDs match `tableIdOf(tableName)` (default `defaultTxTableId`) so `TxChange.tbl` lookups match directly.
 */
export function buildLiveTableCatalog(
  sql: SqlStorage,
  manifest: Record<string, unknown> | null,
  tableIdOf: (tableName: string) => number = defaultTxTableId,
): LiveTableCatalog {
  const visibilityPlans = new Map<string, VisibilityPlan>();
  const replicatedFilter = new Map<string, Set<string> | null>();
  if (manifest) {
    const mod = replicaModule("", manifest);
    for (const [tableName, plan] of mod.visibility) {
      visibilityPlans.set(tableName, plan);
    }
    for (const fn of mod.functions.values()) {
      const def = fn.replica;
      if (!def || !def.table) continue;
      if (def.columns.length === 0) {
        replicatedFilter.set(def.table, null);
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

  const byTable = new Map<string, { withoutRowid: boolean; columns: Array<{ name: string; type: string }> }>();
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
      entry = { withoutRowid: /WITHOUT\s+ROWID/i.test(tblSql), columns: [] };
      byTable.set(tblName, entry);
      orderedNames.push(tblName);
    }
    entry.columns.push({ name: colName, type: colType });
  }

  const hasVisibilityPlans = visibilityPlans.size > 0;
  const useManifestFilter = replicatedFilter.size > 0;
  const tablesById = new Map<number, LiveTableMeta>();

  for (let i = 0; i < orderedNames.length; i++) {
    const tblName = orderedNames[i]!;
    if (useManifestFilter && !replicatedFilter.has(tblName)) continue;
    const plan = visibilityPlans.get(tblName);
    if (hasVisibilityPlans && plan === undefined) continue;
    const entry = byTable.get(tblName)!;

    let hasRid = false;
    let hasVer = false;
    for (let c = 0; c < entry.columns.length; c++) {
      const cname = entry.columns[c]!.name;
      if (cname === "rid") hasRid = true;
      else if (cname === "ver") hasVer = true;
    }
    if (!hasRid && entry.withoutRowid) continue;

    const allowedCols = useManifestFilter ? replicatedFilter.get(tblName) ?? null : null;
    const selectParts: string[] = [
      hasRid ? '"rid"' : "rowid AS rid",
      hasVer ? '"ver"' : "1 AS ver",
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

    const tbl = tableIdOf(tblName);
    tablesById.set(tbl, {
      tbl,
      tableName: tblName,
      selectColumnsSql: selectParts.join(", "),
      ridColumnSql: hasRid ? '"rid"' : "rowid",
      cols,
      columnNames,
      hasRid,
      plan,
    });
  }

  return { tablesById, hasVisibilityPlans };
}

function rawRowToJsonObject(meta: LiveTableMeta, row: readonly SqlStorageValue[]): JsonObject {
  const obj: JsonObject = {};
  if (meta.hasRid) obj.rid = row[0] as JsonValue;
  for (let i = 0; i < meta.columnNames.length; i++) {
    const v = row[i + 2];
    obj[meta.columnNames[i]!] = (v === undefined ? null : v) as JsonValue;
  }
  return obj;
}

function findSubscriptionForTable(
  subscriptions: ReadonlyMap<string, Subscription>,
  tableName: string,
): Subscription | undefined {
  const iter = subscriptions.values();
  for (;;) {
    const next = iter.next();
    if (next.done) break;
    if (next.value.definition.table === tableName) return next.value;
  }
  return undefined;
}

type RowVisibilityPredicate = (row: readonly SqlStorageValue[]) => boolean;

interface TableClassDecision {
  readonly token: string;
  readonly predicate: RowVisibilityPredicate;
}

const ALWAYS_TRUE: RowVisibilityPredicate = () => true;
const ALWAYS_FALSE: RowVisibilityPredicate = () => false;

function decisionForConnectionTable(
  conn: PackedConnectionSnapshot,
  meta: LiveTableMeta,
  hasVisibilityPlans: boolean,
): TableClassDecision {
  const plan = meta.plan;
  if (plan === undefined) {
    return hasVisibilityPlans
      ? { token: "deny", predicate: ALWAYS_FALSE }
      : { token: "all", predicate: ALWAYS_TRUE };
  }
  if (isPublicVisibilityPlan(plan)) {
    return { token: "pub", predicate: ALWAYS_TRUE };
  }
  const byRole = roleOnlyValue(plan.predicate, conn.session.member.role);
  if (byRole === true) {
    return { token: "all", predicate: ALWAYS_TRUE };
  }
  if (byRole === false) {
    return { token: "deny", predicate: ALWAYS_FALSE };
  }

  // Prefer the connection's already-resolved open subscription (includes principal sets, grants, inherited parents).
  const sub = findSubscriptionForTable(conn.subscriptions, meta.tableName);
  if (sub !== undefined) {
    const handle = sub.mask.get(sub.plan, sub.resolved, sub.visibilityScope);
    if (handle.kind === "compiled" && !handle.member.hasMemberAtoms) {
      const resolved = sub.resolved;
      const subPlan = sub.plan;
      return {
        token: `cls:${handle.member.klass.stableId}`,
        predicate: (row) => rowMatches(subPlan, resolved, rawRowToJsonObject(meta, row)),
      };
    }
    const resolved = sub.resolved;
    const subPlan = sub.plan;
    return {
      token: `mem:${conn.session.member.id}:${resolved.fingerprint}`,
      predicate: (row) => rowMatches(subPlan, resolved, rawRowToJsonObject(meta, row)),
    };
  }

  // For checkpoint-booted WLP1 clients without an open legacy subscription, evaluate pure in-memory plans
  // (role/permission/eq/eqContext with no sets or parent inheritance); fail closed if sets/inherits are required.
  if (activeSets(plan, conn.session.member.role).size === 0 && inheritedTables(plan).length === 0) {
    const direct: Record<string, string> = {
      "account.id": conn.session.identity.account.id,
      "member.id": conn.session.member.id,
      "tenant.id": conn.session.route.tenantId,
    };
    const syntheticResolved: ResolvedVisibility = {
      ephemeralMember: false,
      revision: 0,
      direct,
      role: conn.session.member.role,
      permissions: (conn.session.member.permissions ?? {}) as JsonValue,
      sets: new Map(),
      fingerprint: "",
      inherited: new Map(),
      indexes: new Map(),
    };
    return {
      token: `mem:${conn.session.member.id}:${conn.session.member.role}:${conn.session.member.membershipRevision}`,
      predicate: (row) => rowMatches(plan, syntheticResolved, rawRowToJsonObject(meta, row)),
    };
  }

  // Fail closed when a restricted plan requires SQL sets/inheritance and the socket has not opened that table.
  return { token: "deny", predicate: ALWAYS_FALSE };
}

export interface PreparedLiveWlp1Fanout {
  readonly specs: ReadonlyMap<number, FanoutTableSpec>;
  readonly subscribers: readonly Wlp1Subscriber[];
}

/**
 * Prepares visibility-safe `FanoutTableSpec`s and `Wlp1Subscriber[]` for a live committed `TxChange[]` batch.
 * Returns `null` when there are no eligible `packedPages` subscribers or no exposed touched tables.
 */
export function prepareLiveWlp1Fanout(
  catalog: LiveTableCatalog,
  changes: readonly TxChange[],
  connections: readonly PackedConnectionSnapshot[],
): PreparedLiveWlp1Fanout | null {
  if (changes.length === 0 || connections.length === 0) return null;

  const touchedMetas: LiveTableMeta[] = [];
  const seenTbls = new Set<number>();
  for (let i = 0; i < changes.length; i++) {
    const tbl = changes[i]!.tbl;
    if (seenTbls.has(tbl)) continue;
    const meta = catalog.tablesById.get(tbl);
    if (meta === undefined) continue;
    seenTbls.add(tbl);
    touchedMetas.push(meta);
  }
  if (touchedMetas.length === 0) return null;

  const classKeyBySig = new Map<string, number>();
  const predicatesByTbl = new Map<number, Map<number, RowVisibilityPredicate>>();
  for (let t = 0; t < touchedMetas.length; t++) {
    predicatesByTbl.set(touchedMetas[t]!.tbl, new Map());
  }

  const subscribers: Wlp1Subscriber[] = [];
  let packedCount = 0;
  let nextClassKey = 1;

  for (let i = 0; i < connections.length; i++) {
    const conn = connections[i]!;
    if (conn.session.anonymous) continue;
    if (!conn.packedPages) {
      subscribers.push({
        connectionId: conn.connectionId,
        host: conn.host,
        memberId: conn.session.member.id,
        classKey: 0,
        packedPages: false,
      });
      continue;
    }

    const decisions = new Array<TableClassDecision>(touchedMetas.length);
    const sigParts = new Array<string>(touchedMetas.length);
    for (let t = 0; t < touchedMetas.length; t++) {
      const d = decisionForConnectionTable(conn, touchedMetas[t]!, catalog.hasVisibilityPlans);
      decisions[t] = d;
      sigParts[t] = d.token;
    }
    const sig = sigParts.join("|");
    let classKey = classKeyBySig.get(sig);
    if (classKey === undefined) {
      classKey = nextClassKey++;
      classKeyBySig.set(sig, classKey);
      for (let t = 0; t < touchedMetas.length; t++) {
        predicatesByTbl.get(touchedMetas[t]!.tbl)!.set(classKey, decisions[t]!.predicate);
      }
    }

    subscribers.push({
      connectionId: conn.connectionId,
      host: conn.host,
      memberId: conn.session.member.id,
      classKey,
      packedPages: true,
    });
    packedCount++;
  }

  if (packedCount === 0) return null;

  const specs = new Map<number, FanoutTableSpec>();
  for (let t = 0; t < touchedMetas.length; t++) {
    const meta = touchedMetas[t]!;
    const byClass = predicatesByTbl.get(meta.tbl)!;
    specs.set(meta.tbl, {
      tbl: meta.tbl,
      tableName: meta.tableName,
      selectColumnsSql: meta.selectColumnsSql,
      ridColumnSql: meta.ridColumnSql,
      cols: meta.cols,
      visibleToClass: (classKey, row) => {
        const pred = byClass.get(classKey);
        return pred !== undefined ? pred(row) : false;
      },
    });
  }

  return { specs, subscribers };
}
