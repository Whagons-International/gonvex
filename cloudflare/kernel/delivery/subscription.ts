// `replica.open`: a cold snapshot or a resume, and the subscription it
// installs (replica.rs `open_replica_with`, `ReplicaSubscription`,
// `SnapshotPages`; replica_cursor.rs `cursor_resumable`).
//
// Everything here runs while the caller holds the tenant's invocation queue,
// so every read of one open sees the same committed state. Rows are never
// collected beyond `RETAIN_BYTES`: a larger window is scanned twice, once for
// its digest and boundary and once to stream its pages.

import { sha256Hex } from "../capture/digest.ts";
import type { TenantSession } from "../session/ports.ts";
import type { StorageSession } from "../storage/index.ts";
import { HandleCache } from "../visibility/class.ts";
import { get, serdeJson, sortedText, truthy, type JsonObject, type JsonValue } from "../visibility/json.ts";
import { inheritedTables, type VisibilityExpression, type VisibilityPlan } from "../visibility/plan.ts";
import { resolveMember, resolveWithParents, resolvedDependencyColumns } from "../visibility/principal.ts";
import type { ResolvedVisibility } from "../visibility/resolved.ts";
import type { VisibilityRegistry } from "../visibility/tenant.ts";
import { Aggregate, canonical, hashesDigest, stableJson, utf8Length } from "./canonical.ts";
import { bounded, type ReplicaDefinition, type ReplicaModule } from "./definition.ts";
import {
  argsText,
  createSnapshotPageStamp,
  deltaFrame,
  deltaFrameRawUpserts,
  errorFrame,
  needHashesFrame,
  readyFrame,
  snapshotFrame,
  snapshotFrameRaw,
  snapshotPage,
  stampSnapshotPage,
  type Cursor,
  type PageMetadata,
} from "./frames.ts";
import { CollapsedChanges, readChangeRows, readClock, type LogChange, type LogSql } from "./log.ts";
import { boundedSqlVisibility, tableChangeRelevance } from "./rules.ts";
import { scanPlan, scanWindow, type ScanPlan, type ScannedRow, type ScanProgress } from "./scan.ts";
import {
  decodeAllRowsJson,
  decodeInlineHashesJson,
  decodePageSlice,
  decodeRowHash,
  decodeRowKey,
  decodeRowText,
  packSnapshotRows,
  snapshotCache,
  wholeSetDigestOf,
  type CachedSnapshot,
} from "./snapshot-cache.ts";
import { span } from "./spans.ts";
import { collectionFiltersAdmit, errors, isObject, projectRow, ReplicaError, visible, type ReplicaWindow } from "./window.ts";

export { argsText };

/** Legacy snapshot pages (replica.rs `SNAPSHOT_PAGE_BYTES`, `SNAPSHOT_PAGE_ROWS`). */
export const PAGE_BYTES = 256 * 1024;
export const PAGE_ROWS = 512;
/** Inline `hashes` in a non-paged snapshot below this many rows (`INLINE_SNAPSHOT_HASH_LIMIT`). */
export const INLINE_HASH_LIMIT = 2048;
/** Row text an open keeps before switching to two passes (128 MB isolates). */
export const RETAIN_BYTES = 4 << 20;
/** Row text read between drains of the socket channel. */
export const CHUNK_BYTES = 2 << 20;
/** A non-paged snapshot frame must stay under the platform's outbound limit (0018). */
export const MAX_SNAPSHOT_FRAME_BYTES = 32 * 1024 * 1024 - 1024;

/** One open Replica Collection of one connection. Holds no rows. */
export interface Subscription {
  readonly id: string;
  readonly path: string;
  readonly args: JsonValue;
  /** Arguments as serde writes them: the stream identity and the shared-decision key. */
  readonly argsText: string;
  readonly definition: ReplicaDefinition;
  readonly plan: VisibilityPlan;
  readonly visibilityScope: string;
  cursor: Cursor;
  resolved: ResolvedVisibility;
  digest: Aggregate;
  window: ReplicaWindow;
  /** The compiled visibility binding of `resolved`; released on removal and rebind. */
  readonly mask: HandleCache;
  concernTables?: Set<string>;
  parentAclColumns?: Map<string, Set<string>>;
}

/** The client's open request (decoded by the session layer). */
export interface OpenRequest {
  readonly initial?: import("./protocol").InitialRequestRef;
  readonly bootstrapId?: string;
  readonly id: string;
  readonly path: string;
  readonly args: JsonValue;
  readonly cursor?: { readonly epoch: string; readonly revision: number };
  readonly keys: readonly string[];
  readonly hashes: Readonly<Record<string, string>>;
  readonly digest?: string;
  readonly fullIntegrity: boolean;
}

export interface OpenContext {
  readonly session: TenantSession;
  readonly module: ReplicaModule | undefined;
  /** `replicaSetDigest` negotiated. */
  readonly sumNegotiated: boolean;
  /** `replicaSnapshotPages` negotiated without native rows: legacy pages. */
  readonly paged: boolean;
  readonly scope: string;
  readonly visibilityScope: string;
  readonly registry: VisibilityRegistry;
  /** One synchronous body in one Query invocation (the caller holds the invocation queue across calls). */
  readonly read: <T>(body: (db: StorageSession) => T) => Promise<T>;
  /** Frames for this socket, in order. */
  readonly emit: (frames: string[]) => void;
  /** Resolves when what was emitted has left this object (backpressure between chunks). */
  readonly drain: () => Promise<void>;
  readonly progress?: ScanProgress;
}

/**
 * X17d: only plans whose visibility does not inherit from parent rows are cached. A child's visibility also depends on
 * parent rows, `via` rows and the parents' own principal tables, which the validity check does not cover (#528 review).
 */
export function cacheableVisibility(plan: VisibilityPlan): boolean {
  return plan.version !== 2 || inheritedTables(plan).length === 0;
}

/**
 * Reduces a visibility expression to its row-dependent residual under `resolved`.
 *
 * Two members with the same reduced residual admit the exact same set of rows
 * for every possible table state:
 * - Row-independent atoms (`public`, `role`, `permission`, materialized `nonEmpty`)
 *   evaluate to booleans and short-circuit `and`/`or`/`not`.
 * - Materialized `inSet` atoms embed their exact sorted token list (empty -> `false`).
 * - `eqContext` atoms embed the exact `resolved.direct[context]` value (so per-member
 *   `eqContext(..., "member.id")` never collides across members, while `role("admin")
 *   OR eqContext(..., "member.id")` short-circuits to `true` for admins and shares!).
 * - Legacy unmaterialized SQL sets (`plan.version !== 2 && isBounded`) fail closed by
 *   embedding `resolved.direct`.
 */
function residualVisibility(
  expression: VisibilityExpression,
  plan: VisibilityPlan,
  resolved: ResolvedVisibility,
  isBounded: boolean,
): JsonValue {
  switch (expression.operator) {
    case "public":
      return true;
    case "role":
      return typeof expression.value === "string" && resolved.role === expression.value;
    case "permission":
      return typeof expression.value === "string" && truthy(get(resolved.permissions, expression.value));
    case "nonEmpty": {
      if (plan.version === 2 || !isBounded) {
        return (resolved.sets.get(expression.set)?.size ?? 0) > 0;
      }
      return ["nonEmptySql", expression.set, { ...resolved.direct }];
    }
    case "eq":
      return ["eq", expression.column, expression.value ?? null];
    case "eqContext":
      return ["eqC", expression.column, resolved.direct[expression.context] ?? null];
    case "inSet": {
      if (plan.version === 2 || !isBounded) {
        const tokens = resolved.sets.get(expression.set);
        if (!tokens || tokens.size === 0) return false;
        return ["in", expression.column, sortedText(tokens)];
      }
      return ["inSql", expression.column, expression.set, { ...resolved.direct }];
    }
    case "not": {
      const child = expression.children[0];
      if (!child) return false;
      const evaluated = residualVisibility(child, plan, resolved, isBounded);
      return typeof evaluated === "boolean" ? !evaluated : ["not", evaluated];
    }
    case "and": {
      const kept: JsonValue[] = [];
      const kids = expression.children;
      for (let i = 0; i < kids.length; i++) {
        const evaluated = residualVisibility(kids[i]!, plan, resolved, isBounded);
        if (evaluated === false) return false;
        if (evaluated !== true) kept.push(evaluated);
      }
      if (kept.length === 0) return true;
      if (kept.length === 1) return kept[0]!;
      return ["and", ...kept];
    }
    case "or": {
      const kept: JsonValue[] = [];
      const kids = expression.children;
      for (let i = 0; i < kids.length; i++) {
        const evaluated = residualVisibility(kids[i]!, plan, resolved, isBounded);
        if (evaluated === true) return true;
        if (evaluated !== false) kept.push(evaluated);
      }
      if (kept.length === 0) return false;
      if (kept.length === 1) return kept[0]!;
      return ["or", ...kept];
    }
    default:
      // Fail closed on any inherited or unknown operator: bind to the member's full fingerprint.
      return ["member", resolved.fingerprint];
  }
}

/**
 * Class-keyed visibility fingerprint: identical for any two members whose resolved
 * visibility admits the exact same rows on `plan`; guaranteed distinct whenever any
 * role, permission, token set, or context consulted by the residual predicate differs.
 */
export function visibilityClassFingerprint(
  plan: VisibilityPlan,
  resolved: ResolvedVisibility,
  isBounded: boolean,
): string {
  const residual = residualVisibility(plan.predicate, plan, resolved, isBounded);
  return sha256Hex(serdeJson([plan.version ?? 1, plan.table, plan.key, residual]));
}

/** X17d: whether any transaction in (since, through] wrote one of `tables` (one indexed probe, no change rows read). */
export function tablesChanged(db: StorageSession, since: number, through: number, tables: readonly string[]): boolean {
  const len = tables.length;
  if (!len) return false;
  let marks = "$3";
  for (let i = 1; i < len; i++) marks += `,$${i + 3}`;
  const params: unknown[] = new Array(len + 2);
  params[0] = since;
  params[1] = through;
  for (let i = 0; i < len; i++) params[i + 2] = tables[i];
  return db.run(`SELECT 1 FROM _gonvex_sync_changes WHERE revision > $1 AND revision <= $2 AND table_name IN (${marks}) LIMIT 1`, params).rows.length > 0;
}

/** Sorted, deduplicated table list covering dependency/permission tables, the target table, and optionally `members`. */
export function collectWatchTables(plan: VisibilityPlan, resolved: ResolvedVisibility, targetTable: string, includeMembers: boolean): string[] {
  const seen = new Set<string>();
  const deps = resolvedDependencyColumns(plan, resolved).tables();
  const out: string[] = [];
  const pushUnique = (table: string) => {
    if (!seen.has(table)) {
      seen.add(table);
      out.push(table);
    }
  };
  const depArr = Array.from(deps);
  for (let i = 0; i < depArr.length; i++) pushUnique(depArr[i]!);
  pushUnique(targetTable);
  if (includeMembers) pushUnique("members");
  out.sort();
  return out;
}

/** #528 re-review 3: the schema generation each registry's schema-derived caches were last checked against. */
const schemaSeen = new WeakMap<object, number>();
export function noteSchema(registry: VisibilityRegistry, generation: number): void {
  if (schemaSeen.get(registry) === generation) return;
  registry.principals.invalidateSchema();
  schemaSeen.set(registry, generation);
}

const moduleIds = new WeakMap<object, number>();
let nextModuleId = 0;
function moduleId(module: object | undefined): number {
  if (!module) return 0;
  let id = moduleIds.get(module);
  if (id === undefined) { id = ++nextModuleId; moduleIds.set(module, id); }
  return id;
}

/**
 * Class-keyed snapshot cache key: combines module generation, tenant id, collection path,
 * canonical args, resolved visibility class fingerprint, and framing mode (NO `member.id`,
 * NO `scope`/`visibilityScope`). Undefined when the session has no member.
 */
export function snapshotKey(
  request: OpenRequest,
  context: Pick<OpenContext, "session" | "module" | "paged">,
  classFingerprint: string,
  paged = context.paged,
): string | undefined {
  if (!context.session.member?.id) return undefined;
  return [
    moduleId(context.module),
    context.session.route.tenantId,
    request.path,
    stableJson((request.args ?? {}) as JsonValue),
    classFingerprint,
    paged ? "paged" : "snapshot",
  ].join("\u0000");
}

/** `cursor_resumable`: only within the retained history of the current epoch. */
export function cursorResumable(client: OpenRequest["cursor"], current: Cursor, retained: number): boolean {
  return client !== undefined && client.epoch === current.epoch && client.revision <= current.revision && client.revision >= retained;
}

type DigestRequest = "aggregate" | "wholeSet" | "reconcile";

export class PageWriter {
  private rows: string[] = [];
  private bytes: number;
  private sequence = 0;
  private readonly snapshotId = crypto.randomUUID();
  private readonly pending: string[] = [];

  constructor(private readonly base: { id: string; cursor: Cursor; meta: PageMetadata }, private readonly digestShape: string) {
    this.bytes = this.reserve();
  }

  /** `serde_json::to_vec(&self.page(Vec::new(), true)).len() + 1`. */
  private reserve(): number {
    return utf8Length(snapshotPage({ ...this.base, snapshotId: this.snapshotId, sequence: this.sequence, last: true, rows: [], digest: this.digestShape })) + 1;
  }

  push(text: string): void {
    let rowBytes = utf8Length(text) + (this.rows.length ? 1 : 0);
    if (this.rows.length && (this.bytes + rowBytes > PAGE_BYTES || this.rows.length === PAGE_ROWS)) {
      this.pending.push(snapshotPage({ ...this.base, snapshotId: this.snapshotId, sequence: this.sequence, last: false, rows: this.rows }));
      this.sequence += 1;
      this.rows = [];
      this.bytes = this.reserve();
      rowBytes -= 1;
    }
    this.rows.push(text);
    this.bytes += rowBytes;
  }

  /** Pages completed since the last call. */
  take(): string[] {
    return this.pending.splice(0);
  }

  finish(digest: string): string[] {
    this.pending.push(snapshotPage({ ...this.base, snapshotId: this.snapshotId, sequence: this.sequence, last: true, rows: this.rows, digest }));
    this.rows = [];
    return this.take();
  }
}

function requestedSumDigest(request: OpenRequest, negotiated: boolean): boolean {
  const sum = request.digest?.startsWith("sum128-v1:") ?? false;
  if (sum && !negotiated) throw errors.digestNotNegotiated();
  return sum;
}

function validateArgs(definition: ReplicaDefinition, rawArgs: JsonValue): void {
  if (!isObject(rawArgs)) throw errors.invalidArguments();
  const filters = definition.equalFilters;
  for (let i = 0; i < filters.length; i++) {
    if (!Object.hasOwn(rawArgs, filters[i]![1])) throw errors.invalidArguments();
  }
}

export function resolveCollection(
  db: StorageSession,
  context: Pick<OpenContext, "module" | "registry" | "session">,
  definition: ReplicaDefinition,
  plan: VisibilityPlan,
  revision: number,
  knownClock?: ReturnType<typeof readClock>,
): ResolvedVisibility {
  const module = context.module!;
  if (plan.version === 2) {
    const acl = context.registry.acl.ensure(db, module.visibility, [plan]);
    const clock = knownClock ?? readClock(sqlOf(db));
    return resolveWithParents(db, context.session, plan, revision, module.visibility, acl, undefined, {
      cache: context.registry.principals, clock: { epoch: clock.epoch, revision: clock.revision, retained: clock.retained },
    });
  }
  // `resolve_for_query` keeps legacy sets in SQL for bounded collections; `resolve` materializes them.
  return resolveMember(db, context.session, plan, revision, !bounded(definition));
}

/** The K01 session as the log reader's `sql.exec` shape (kernel statements, no admission). */
export function sqlOf(db: StorageSession): LogSql {
  return {
    exec: (sql: string, ...bindings: unknown[]) => {
      let n = 0;
      const text = sql.replace(/\?/g, () => `$${++n}`);
      const result = db.run(text, bindings);
      return {
        toArray: () => {
          const names = result.columnNames;
          const colCount = names.length;
          const rows = result.rows;
          const out = new Array<Record<string, SqlStorageValue>>(rows.length);
          for (let r = 0; r < rows.length; r++) {
            const row = rows[r]!;
            const obj: Record<string, SqlStorageValue> = {};
            for (let c = 0; c < colCount; c++) obj[names[c]!] = row[c] ?? null;
            out[r] = obj;
          }
          return out;
        },
      };
    },
  };
}

/**
 * Opens one collection. Emits its frames (pages or a snapshot, a resume
 * delta, `replica.ready`, or `replica.needHashes` / `replica.error`) through
 * `context.emit` and returns the installed subscription, if any.
 */
export async function openReplica(request: OpenRequest, context: OpenContext): Promise<Subscription | undefined> {
  const fail = (error: unknown) => {
    context.emit([errorFrame(request.id, request.path, error instanceof Error ? error.message : String(error))]);
    return undefined;
  };
  try {
    return await open(request, context);
  } catch (error) {
    if (!(error instanceof ReplicaError)) console.error("delivery: replica open failed", error);
    return fail(error);
  }
}

interface CacheProbeResult {
  readonly key: string | undefined;
  readonly fingerprint: string;
  readonly schema: number;
  readonly cached: CachedSnapshot | undefined;
  readonly why: string;
}

/**
 * Synchronous SnapshotCache probe inside the open's initial `context.read` transaction.
 * Eliminates a second `storage.invoke("query")` round-trip and allows skipping `scanPlan`
 * altogether on cache hits.
 */
function probeSnapshotCacheSync(
  db: StorageSession,
  request: OpenRequest,
  context: OpenContext,
  definition: ReplicaDefinition,
  plan: VisibilityPlan,
  resolved: ResolvedVisibility,
  clock: ReturnType<typeof readClock>,
  readOnly: boolean,
): CacheProbeResult {
  if (!cacheableVisibility(plan)) {
    return { key: undefined, fingerprint: "", schema: -1, cached: undefined, why: "uncacheable" };
  }
  const fingerprint = visibilityClassFingerprint(plan, resolved, bounded(definition));
  let key = snapshotKey(request, context, fingerprint, context.paged);
  if (key === undefined) return { key: undefined, fingerprint: "", schema: -1, cached: undefined, why: "uncacheable" };
  let lookupKey = key;
  let cached = snapshotCache.get(context.registry, lookupKey);
  // Warm/resumable opens do not depend on framing mode: reuse an entry cached under the other mode if present.
  if (readOnly && !cached) {
    const altKey = snapshotKey(request, context, fingerprint, !context.paged);
    if (altKey !== undefined) {
      const alt = snapshotCache.get(context.registry, altKey);
      if (alt) {
        lookupKey = altKey;
        cached = alt;
      }
    }
  }
  // Warm/resumable opens do not populate the cache (we don't retain full row payloads on digest-only scans);
  // bail out early before any SQL probe when nothing is cached.
  if (readOnly && !cached) return { key, fingerprint, schema: -1, cached: undefined, why: "absent" };
  let why = cached ? "" : "absent";
  if (cached && cached.fingerprint !== fingerprint) {
    cached = undefined;
    why = "fingerprint";
  }
  if (cached && (cached.epoch !== clock.epoch || cached.revision < clock.retained || cached.revision > clock.revision)) {
    snapshotCache.delete(context.registry, lookupKey);
    cached = undefined;
    why = "history";
  }
  if (readOnly && !cached) return { key, fingerprint, schema: -1, cached: undefined, why };

  const schema = db.schemaGeneration;
  noteSchema(context.registry, schema);
  const tables = collectWatchTables(plan, resolved, definition.table, true);
  // #528 re-review: the change-log probe only sees tables the log records under their own name. A table with
  // capture `metadata`/`derived`, `owned` storage or logical-record storage changes without a row under its name
  // (a legacy bounded plan keeps its sets in SQL, so the fingerprint cannot see them either): such a collection is
  // neither stored nor served, as the principal cache refuses the same inputs (principal-cache.ts `store`).
  const captured = context.registry.principals.capturedTables(db);
  for (let i = 0; i < tables.length; i++) {
    if (!captured.has(tables[i]!)) {
      return { key: undefined, fingerprint, schema, cached: undefined, why: "uncaptured" };
    }
  }
  if (cached && cached.schema !== schema) {
    snapshotCache.delete(context.registry, lookupKey);
    return { key, fingerprint, schema, cached: undefined, why: "schema" };
  }
  if (cached && cached.revision < clock.revision) {
    if (tablesChanged(db, cached.revision, clock.revision, tables)) {
      snapshotCache.delete(context.registry, lookupKey);
      return { key, fingerprint, schema, cached: undefined, why: "changed" };
    }
  }
  return { key, fingerprint, schema, cached, why };
}

async function open(request: OpenRequest, context: OpenContext): Promise<Subscription | undefined> {
  const sum = requestedSumDigest(request, context.sumNegotiated);
  if (context.session.anonymous) throw new ReplicaError("authenticate with an active tenant before opening a Replica Collection");
  const module = context.module;
  if (!module) throw errors.moduleMissing();
  const fn = module.functions.get(request.path);
  if (!fn || fn.kind !== "query" || fn.delivery !== "replica" || !fn.replica) throw errors.functionMissing(request.path);
  const definition = fn.replica;
  const plan = module.visibility.get(definition.table);
  if (!plan) throw errors.visibilityMissing(definition.table);
  validateArgs(definition, request.args);

  const requested: DigestRequest = request.digest && !request.fullIntegrity && Object.keys(request.hashes).length === 0
    ? (request.digest.startsWith("xor1:") || sum ? "aggregate" : "wholeSet")
    : "reconcile";

  // Single synchronous read: clock, principal, cache probe, and (only on cache miss) scan statement + aggregate changes.
  const begun = await context.read((db) => {
    // #528 re-review 3/4: a schema generation this registry has not seen yet (a migration ran while this module stayed
    // active) re-reads the principal cache and the captured set before anything resolves through them. ACL indexes
    // are left to `activate`: poisoning them here would turn live `inherits` subscriptions' deltas into resyncs.
    noteSchema(context.registry, db.schemaGeneration);
    const clock = readClock(sqlOf(db));
    const resolved = resolveCollection(db, context, definition, plan, clock.revision, clock);
    const resumable = cursorResumable(request.cursor, clock, clock.retained);

    let aggregateChanges: LogChange[] | undefined;
    let aggregateNeedHashes = false;
    if (resumable && requested === "aggregate") {
      const after = request.cursor?.revision ?? 0;
      const tables = collectWatchTables(plan, resolved, definition.table, false);
      const changes: LogChange[] = [];
      if (after < clock.revision) {
        readChangeRows(sqlOf(db), after, clock.revision, tables, (c) => changes.push(c));
      }
      aggregateChanges = changes;
      if (boundedSqlVisibility(definition, plan, resolved) || tableChangeRelevance(definition.table, plan, resolved, changes)[1]) {
        aggregateNeedHashes = true;
      }
    }

    const probe: CacheProbeResult = aggregateNeedHashes
      ? { key: undefined, fingerprint: "", schema: -1, cached: undefined, why: "needHashes" }
      : probeSnapshotCacheSync(db, request, context, definition, plan, resolved, clock, resumable);

    const scan: ScanPlan | undefined = (!probe.cached && !aggregateNeedHashes)
      ? scanPlan(definition, plan, resolved, request.args, db.catalogOf(definition.table).columns)
      : undefined;

    return { clock, resolved, resumable, probe, scan, aggregateChanges, aggregateNeedHashes };
  });

  const { clock, resolved, resumable, probe, scan } = begun;
  const cursor: Cursor = { epoch: clock.epoch, revision: clock.revision };
  const digest = new Aggregate(sum ? "sum128-v1" : "xor1");
  const meta = (truncated: boolean): PageMetadata => ({ path: request.path, definition, scope: context.scope, visibilityScope: context.visibilityScope, truncated });
  const scanAll = (visit: (row: ScannedRow) => boolean | void, light = false) => scanWindow(context.read, definition, scan!, visit, {
    chunkBytes: CHUNK_BYTES, between: context.drain, light, ...(context.progress ? { progress: context.progress } : {}),
  });
  let window: ReplicaWindow;

  if (!resumable) {
    const { key, fingerprint, schema, cached, why } = probe;
    if (cached) snapshotCache.stats.hits++; else if (key !== undefined) snapshotCache.stats.misses++;
    span("tenant.snapshotCache", { path: request.path, result: cached ? "hit" : key === undefined ? "uncacheable" : `miss:${why}` });
    window = await coldSnapshot(
      request, context, scanAll, digest, cursor, meta, cached,
      key === undefined ? undefined : (rows, scanned, maxPageBodyBytes) => {
        const packed = packSnapshotRows(rows, {
          paged: context.paged,
          maxPageBodyBytes,
          pageRows: PAGE_ROWS,
          inlineHashLimit: INLINE_HASH_LIMIT,
        });
        const entry: CachedSnapshot = {
          epoch: clock.epoch,
          revision: clock.revision,
          fingerprint,
          schema,
          packed: packed.packed,
          aggregate: packed.aggregate,
          wholeSetDigest: packed.wholeSetDigest,
          inlineHashesBytes: packed.inlineHashesBytes,
          pageSlices: packed.pageSlices,
          maxPageBodyBytes: packed.maxPageBodyBytes,
          window: scanned,
          bytes: packed.bytes,
        };
        snapshotCache.set(context.registry, key, entry);
        return entry;
      },
    );
  } else if (requested === "aggregate") {
    if (begun.aggregateNeedHashes) {
      context.emit([needHashesFrame(request.id, request.path)]);
      return undefined;
    }
    const { cached } = probe;
    if (cached) {
      snapshotCache.stats.hits++;
      digest.restore(cached.aggregate);
      window = { ...cached.window };
    } else {
      window = await scanAll((row) => { digest.add(row.hash); });
    }
    const prior = digest.clone();
    const upserts = new Map<string, JsonObject>();
    const upsertIds: string[] = [];
    const deleted = new Set<string>();
    const deletedIds: string[] = [];
    const image = (row: JsonValue): { row: JsonObject; hash: string } | undefined => {
      if (row === null || !collectionFiltersAdmit(row, request.args, definition) || !visible(plan, resolved, row)) return undefined;
      const projection = projectRow(row, definition);
      return { row: projection, hash: canonical(projection).hash };
    };
    const collapsed = new CollapsedChanges(begun.aggregateChanges ?? []).table(definition.table);
    for (let i = 0; i < collapsed.length; i++) {
      const change = collapsed[i]!;
      const old = image(change.old);
      const next = image(change.new);
      if (next) prior.remove(next.hash);
      if (old) prior.add(old.hash);
      if ((old && next && old.hash !== next.hash) || (!old && next)) {
        if (!upserts.has(change.rowId)) upsertIds.push(change.rowId);
        upserts.set(change.rowId, next.row);
      } else if (old && !next) {
        if (!deleted.has(change.rowId)) {
          deleted.add(change.rowId);
          deletedIds.push(change.rowId);
        }
      }
    }
    if ((window.truncated && (upserts.size || deleted.size)) || request.digest !== prior.digest()) {
      context.emit([needHashesFrame(request.id, request.path)]);
      return undefined;
    }
    if (upserts.size || deleted.size || !sameCursor(request.cursor, cursor)) {
      upsertIds.sort();
      deletedIds.sort();
      const upsertRows: JsonObject[] = new Array(upsertIds.length);
      for (let i = 0; i < upsertIds.length; i++) upsertRows[i] = upserts.get(upsertIds[i]!)!;
      context.emit([deltaFrame(request.id, { path: request.path, cursor, upserts: upsertRows, deleted: deletedIds, digest: digest.digest(), truncated: window.truncated })]);
    }
  } else if (requested === "wholeSet") {
    const { cached } = probe;
    let currentWholeDigest: string;
    if (cached) {
      snapshotCache.stats.hits++;
      digest.restore(cached.aggregate);
      currentWholeDigest = wholeSetDigestOf(cached);
      window = { ...cached.window };
    } else {
      const hashes = new Map<string, string>();
      window = await scanAll((row) => { digest.add(row.hash); hashes.set(row.key, row.hash); });
      currentWholeDigest = hashesDigest(hashes);
    }
    if (request.digest !== currentWholeDigest) {
      context.emit([needHashesFrame(request.id, request.path)]);
      return undefined;
    }
  } else {
    // The client sent its keys and hashes: only rows whose hash differs, and keys SQL no longer returns.
    const seen = new Set<string>();
    let retained = 0;
    const { cached } = probe;
    if (cached) {
      snapshotCache.stats.hits++;
      digest.restore(cached.aggregate);
      const packed = cached.packed;
      const upsertTexts: string[] = [];
      for (let i = 0; i < packed.count; i++) {
        const key = decodeRowKey(packed, i);
        const hash = decodeRowHash(packed, i);
        if (request.hashes[key] !== hash) {
          const text = decodeRowText(packed, i);
          upsertTexts.push(text);
          retained += text.length;
        }
        seen.add(key);
        if (retained > MAX_SNAPSHOT_FRAME_BYTES) throw new ReplicaError("replica reconcile delta exceeds the outbound frame limit");
      }
      window = { ...cached.window };
      const deleted: string[] = [];
      for (let i = 0; i < request.keys.length; i++) {
        const key = request.keys[i]!;
        if (!seen.has(key)) deleted.push(key);
      }
      if (upsertTexts.length || deleted.length || !sameCursor(request.cursor, cursor)) {
        context.emit([deltaFrameRawUpserts(request.id, { path: request.path, cursor, upsertTexts, deleted, digest: digest.digest(), truncated: window.truncated })]);
      }
    } else {
      const upserts: JsonObject[] = [];
      window = await scanAll((row) => {
        digest.add(row.hash);
        if (request.hashes[row.key] !== row.hash) {
          upserts.push(row.value);
          retained += row.text.length;
        }
        seen.add(row.key);
        if (retained > MAX_SNAPSHOT_FRAME_BYTES) throw new ReplicaError("replica reconcile delta exceeds the outbound frame limit");
      });
      const deleted: string[] = [];
      for (let i = 0; i < request.keys.length; i++) {
        const key = request.keys[i]!;
        if (!seen.has(key)) deleted.push(key);
      }
      if (upserts.length || deleted.length || !sameCursor(request.cursor, cursor)) {
        context.emit([deltaFrame(request.id, { path: request.path, cursor, upserts, deleted, digest: digest.digest(), truncated: window.truncated })]);
      }
    }
  }
  context.emit([readyFrame(request.id, cursor, digest.digest(), definition, request.path, window.truncated)]);
  return {
    id: request.id, path: request.path, args: request.args, argsText: argsText(request.args), definition, plan,
    visibilityScope: context.visibilityScope, cursor, resolved, digest, window, mask: new HandleCache(),
  };
}

const sameCursor = (a: OpenRequest["cursor"], b: Cursor) => a !== undefined && a.epoch === b.epoch && a.revision === b.revision;

/**
 * Emits a cold snapshot directly from a binary-packed `CachedSnapshot`, skipping
 * all SQL scans, per-row canonicalization, hashing, and `JSON.stringify`.
 */
function emitCachedColdSnapshot(
  request: OpenRequest,
  context: OpenContext,
  digest: Aggregate,
  cursor: Cursor,
  meta: PageMetadata,
  cached: CachedSnapshot,
): void {
  const packed = cached.packed;
  if (!context.paged) {
    const inline = packed.count <= INLINE_HASH_LIMIT;
    const frame = snapshotFrameRaw({
      id: request.id,
      rowsJson: decodeAllRowsJson(packed),
      cursor,
      meta,
      ...(inline ? { digest: wholeSetDigestOf(cached), hashesJson: decodeInlineHashesJson(cached) } : {}),
    });
    if (utf8Length(frame) >= MAX_SNAPSHOT_FRAME_BYTES) {
      throw new ReplicaError("replica snapshot exceeds the outbound frame limit; negotiate replicaSnapshotPages");
    }
    context.emit([frame]);
    return;
  }

  const final = digest.digest();
  const snapshotId = crypto.randomUUID();
  const stamp = createSnapshotPageStamp(snapshotId, request.id, cursor, meta, final);
  const slices = cached.pageSlices;
  if (slices && slices.length > 0) {
    const maxSeq = slices.length - 1;
    const callerReserve = utf8Length(stampSnapshotPage(stamp, maxSeq, true, "")) + 1;
    if (cached.maxPageBodyBytes + callerReserve <= PAGE_BYTES) {
      const frames: string[] = new Array(slices.length);
      for (let p = 0; p < slices.length; p++) {
        frames[p] = stampSnapshotPage(stamp, p, p === maxSeq, decodePageSlice(packed, slices[p]!));
      }
      context.emit(frames);
      return;
    }
  }

  // Safe fallback when a caller's unusually long `id`/`scope`/`visibilityScope` would push a cached slice over `PAGE_BYTES`.
  const pages = new PageWriter({ id: request.id, cursor, meta }, final);
  for (let i = 0; i < packed.count; i++) {
    pages.push(decodeRowText(packed, i));
  }
  context.emit(pages.finish(final));
}

/**
 * A cold open: pages (or one snapshot frame) then nothing; the caller's ready
 * follows. Small windows are scanned once and kept; a window over
 * `RETAIN_BYTES` is scanned for its digest and boundary, then again to page it.
 */
async function coldSnapshot(
  request: OpenRequest,
  context: OpenContext,
  scanAll: (visit: (row: ScannedRow) => boolean | void, light?: boolean) => Promise<ReplicaWindow>,
  digest: Aggregate,
  cursor: Cursor,
  meta: (truncated: boolean) => PageMetadata,
  cached?: CachedSnapshot,
  store?: (rows: ScannedRow[], window: ReplicaWindow, maxPageBodyBytes: number) => CachedSnapshot,
): Promise<ReplicaWindow> {
  if (cached) {
    // Class-keyed binary SnapshotCache hit: O(1) digest restore, O(pages) zero-copy UTF-8 slice stamping.
    digest.restore(cached.aggregate);
    const window: ReplicaWindow = { ...cached.window };
    emitCachedColdSnapshot(request, context, digest, cursor, meta(window.truncated), cached);
    return window;
  }

  let kept: ScannedRow[] | undefined = [];
  let keptBytes = 0;
  const window = await scanAll((row) => {
    digest.add(row.hash);
    if (kept) {
      kept.push(row);
      keptBytes += row.text.length;
      if (keptBytes > RETAIN_BYTES) kept = undefined;
    }
  });

  const pageMeta = meta(window.truncated);
  if (kept && store) {
    // Compute a safe page body budget for pre-built page slices using the current envelope plus 4-digit sequence headroom.
    const final = digest.digest();
    const reserve = context.paged
      ? utf8Length(snapshotPage({ id: request.id, cursor, meta: pageMeta, snapshotId: "00000000-0000-0000-0000-000000000000", sequence: 9999, last: true, rows: [], digest: final })) + 1
      : 0;
    const stored = store(kept, { ...window }, Math.max(1, PAGE_BYTES - reserve));
    // Emit directly from the stored binary entry so miss and hit produce identical page splits and boundaries.
    emitCachedColdSnapshot(request, context, digest, cursor, pageMeta, stored);
    return window;
  }

  if (!context.paged) {
    if (!kept) throw new ReplicaError("replica snapshot exceeds the outbound frame limit; negotiate replicaSnapshotPages");
    let inline: Map<string, string> | undefined;
    if (kept.length <= INLINE_HASH_LIMIT) {
      inline = new Map<string, string>();
      for (let i = 0; i < kept.length; i++) inline.set(kept[i]!.key, kept[i]!.hash);
    }
    const texts: string[] = new Array(kept.length);
    for (let i = 0; i < kept.length; i++) texts[i] = kept[i]!.text;
    const frame = snapshotFrame({
      id: request.id, rows: texts, cursor, meta: pageMeta,
      ...(inline ? { digest: hashesDigest(inline), hashes: inline } : {}),
    });
    if (utf8Length(frame) >= MAX_SNAPSHOT_FRAME_BYTES) throw new ReplicaError("replica snapshot exceeds the outbound frame limit; negotiate replicaSnapshotPages");
    context.emit([frame]);
    return window;
  }

  const final = digest.digest();
  const pages = new PageWriter({ id: request.id, cursor, meta: pageMeta }, final);
  if (kept) {
    for (let i = 0; i < kept.length; i++) pages.push(kept[i]!.text);
    context.emit(pages.finish(final));
    return window;
  }

  // Second pass: the same rows (the invocation queue is held), paged as they stream; nothing is hashed again.
  let remaining = window.rows;
  await scanAll((row) => {
    if (remaining-- <= 0) return false;
    pages.push(row.text);
    const done = pages.take();
    if (done.length) context.emit(done);
    return remaining > 0;
  }, true);
  context.emit(pages.finish(final));
  return window;
}
