// `replica.open`: a cold snapshot or a resume, and the subscription it
// installs (replica.rs `open_replica_with`, `ReplicaSubscription`,
// `SnapshotPages`; replica_cursor.rs `cursor_resumable`).
//
// Everything here runs while the caller holds the tenant's invocation queue,
// so every read of one open sees the same committed state. Rows are never
// collected beyond `RETAIN_BYTES`: a larger window is scanned twice, once for
// its digest and boundary and once to stream its pages.

import type { TenantSession } from "../session/ports.ts";
import type { StorageSession } from "../storage/index.ts";
import { HandleCache } from "../visibility/class.ts";
import type { JsonObject, JsonValue } from "../visibility/json.ts";
import type { VisibilityPlan } from "../visibility/plan.ts";
import { resolveMember, resolveWithParents, resolvedDependencyColumns } from "../visibility/principal.ts";
import type { ResolvedVisibility } from "../visibility/resolved.ts";
import type { VisibilityRegistry } from "../visibility/tenant.ts";
import { Aggregate, hashesDigest, utf8Length } from "./canonical.ts";
import { bounded, type ReplicaDefinition, type ReplicaModule } from "./definition.ts";
import { boundedSqlVisibility, tableChangeRelevance } from "./rules.ts";
import { deltaFrame, errorFrame, needHashesFrame, readyFrame, snapshotFrame, snapshotPage, type Cursor, type PageMetadata } from "./frames.ts";
import { CollapsedChanges, readChangeRows, readClock, type LogChange, type LogSql } from "./log.ts";
import { scanPlan, scanWindow, type ScannedRow, type ScanProgress } from "./scan.ts";
import { collectionFiltersAdmit, errors, projectRow, ReplicaError, visible, type ReplicaWindow } from "./window.ts";
import { canonical, stableJson } from "./canonical.ts";
import { retainedRowBytes, snapshotCache, type CachedSnapshot } from "./snapshot-cache.ts";
import { inheritedTables } from "../visibility/plan.ts";
import { span } from "./spans.ts";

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

/** X17d: the resolution the rows were admitted under, parents included (defence in depth: a missed table is a miss). */
export function visibilityFingerprintOf(resolved: ResolvedVisibility): string {
  const parts = [resolved.fingerprint];
  for (const [table, parent] of [...resolved.inherited].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) parts.push(`${table}=${visibilityFingerprintOf(parent.resolved)}`);
  return parts.join("|");
}

/** X17d: whether any transaction in (since, through] wrote one of `tables` (one indexed probe, no change rows read). */
export function tablesChanged(db: StorageSession, since: number, through: number, tables: readonly string[]): boolean {
  if (!tables.length) return false;
  const marks = tables.map((_, index) => `$${index + 3}`).join(",");
  return db.run(`SELECT 1 FROM _gonvex_sync_changes WHERE revision > $1 AND revision <= $2 AND table_name IN (${marks}) LIMIT 1`, [since, through, ...tables] as never).rows.length > 0;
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
 * X17d: the snapshot cache key: what a cold scan's rows depend on besides the data (the table versions are checked
 * separately). Undefined when the session has no member (nothing is cached).
 */
export function snapshotKey(request: OpenRequest, context: Pick<OpenContext, "session" | "module" | "scope" | "visibilityScope">): string | undefined {
  const member = context.session.member;
  if (!member?.id) return undefined;
  return [moduleId(context.module), context.session.route.tenantId, request.path, stableJson((request.args ?? {}) as JsonValue), member.id, member.role,
    stableJson((member.permissions ?? null) as JsonValue), String(member.membershipRevision ?? ""), context.scope, context.visibilityScope].join("\u0000");
}

/** `cursor_resumable`: only within the retained history of the current epoch. */
export function cursorResumable(client: OpenRequest["cursor"], current: Cursor, retained: number): boolean {
  return client !== undefined && client.epoch === current.epoch && client.revision <= current.revision && client.revision >= retained;
}

/** Stable JSON text of arguments (serde with `preserve_order`: the client's key order). */
export const argsText = (args: JsonValue): string => JSON.stringify(args) ?? "null";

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

export function resolveCollection(db: StorageSession, context: Pick<OpenContext, "module" | "registry" | "session">, definition: ReplicaDefinition, plan: VisibilityPlan, revision: number, knownClock?: ReturnType<typeof readClock>): ResolvedVisibility {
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

async function probeSnapshotCache(
  request: OpenRequest,
  context: OpenContext,
  definition: ReplicaDefinition,
  plan: VisibilityPlan,
  resolved: ResolvedVisibility,
  clock: ReturnType<typeof readClock>,
  readOnly: boolean,
): Promise<{ key: string | undefined; fingerprint: string; schema: number; cached: CachedSnapshot | undefined; why: string }> {
  let key = cacheableVisibility(plan) ? snapshotKey(request, context) : undefined;
  if (key === undefined) return { key: undefined, fingerprint: "", schema: -1, cached: undefined, why: "uncacheable" };
  let cached = snapshotCache.get(context.registry, key);
  // Warm/resumable opens do not populate the cache (we don't retain full row payloads on digest-only scans);
  // bail out early before any SQL probe when nothing is cached.
  if (readOnly && !cached) return { key, fingerprint: "", schema: -1, cached: undefined, why: "absent" };
  const fingerprint = visibilityFingerprintOf(resolved);
  let why = cached ? "" : "absent";
  if (cached && cached.fingerprint !== fingerprint) { cached = undefined; why = "fingerprint"; }
  if (cached && (cached.epoch !== clock.epoch || cached.revision < clock.retained || cached.revision > clock.revision)) { cached = undefined; why = "history"; }
  if (readOnly && !cached) return { key, fingerprint, schema: -1, cached: undefined, why };
  const tables = [...new Set([...resolvedDependencyColumns(plan, resolved).tables(), definition.table, "members"])].sort();
  let schema = -1;
  // #528 re-review: the change-log probe only sees tables the log records under their own name. A table with
  // capture `metadata`/`derived`, `owned` storage or logical-record storage changes without a row under its name
  // (a legacy bounded plan keeps its sets in SQL, so the fingerprint cannot see them either): such a collection is
  // neither stored nor served, as the principal cache refuses the same inputs (principal-cache.ts `store`).
  const since = cached?.revision;
  const verdict = await context.read((db) => {
    // #528 re-review 3: a release's migrations (capture changes, rebuilds) run while the previous module stays
    // active, so the registry's cached captured set can be stale. The tenant's schema generation moves on every
    // committed schema change (the migrator's `schemaChanged`, module DDL): a change forgets the registry's
    // schema-derived caches (principal cache included), and an entry from another generation is a miss.
    schema = db.schemaGeneration;
    noteSchema(context.registry, schema);
    const captured = context.registry.principals.capturedTables(db);
    if (!tables.every((table) => captured.has(table))) return "uncaptured";
    if (cached && cached.schema !== schema) return "schema";
    if (since === undefined || since >= clock.revision) return "ok";
    // Re-read the retention bound in the probe's own read: a prune since the first read may have removed rows.
    if (since < readClock(sqlOf(db)).retained) return "history";
    return tablesChanged(db, since, clock.revision, tables) ? "changed" : "ok";
  });
  if (verdict === "uncaptured") { key = undefined; cached = undefined; }
  else if (verdict === "schema") { cached = undefined; why = "schema"; }
  else if (verdict !== "ok" && cached) { cached = undefined; why = verdict; }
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

  // The read: clock, principal, scan statement.
  const begun = await context.read((db) => {
    // #528 re-review 3/4: a schema generation this registry has not seen yet (a migration ran while this module stayed
    // active) re-reads the principal cache and the captured set before anything resolves through them. ACL indexes
    // are left to `activate`: poisoning them here would turn live `inherits` subscriptions' deltas into resyncs.
    noteSchema(context.registry, db.schemaGeneration);
    const clock = readClock(sqlOf(db));
    const resolved = resolveCollection(db, context, definition, plan, clock.revision, clock);
    const scan = scanPlan(definition, plan, resolved, request.args, db.catalogOf(definition.table).columns);
    return { clock, resolved, scan };
  });
  const { clock, resolved, scan } = begun;
  const cursor: Cursor = { epoch: clock.epoch, revision: clock.revision };
  const resumable = cursorResumable(request.cursor, cursor, clock.retained);
  const digest = new Aggregate(sum ? "sum128-v1" : "xor1");
  const requested: DigestRequest = request.digest && !request.fullIntegrity && Object.keys(request.hashes).length === 0
    ? (request.digest.startsWith("xor1:") || sum ? "aggregate" : "wholeSet")
    : "reconcile";
  const meta = (truncated: boolean): PageMetadata => ({ path: request.path, definition, scope: context.scope, visibilityScope: context.visibilityScope, truncated });
  const scanAll = (visit: (row: ScannedRow) => boolean | void, light = false) => scanWindow(context.read, definition, scan, visit, {
    chunkBytes: CHUNK_BYTES, between: context.drain, light, ...(context.progress ? { progress: context.progress } : {}),
  });
  let window: ReplicaWindow;

  if (!resumable) {
    // X17d: the same member's last cold snapshot of this collection, if nothing it reads has changed since.
    const { key, fingerprint, schema, cached, why } = await probeSnapshotCache(request, context, definition, plan, resolved, clock, false);
    if (cached) snapshotCache.stats.hits++; else if (key !== undefined) snapshotCache.stats.misses++;
    span("tenant.snapshotCache", { path: request.path, result: cached ? "hit" : key === undefined ? "uncacheable" : `miss:${why}` });
    window = await coldSnapshot(request, context, scanAll, digest, cursor, meta, cached,
      key === undefined ? undefined : (rows) => {
        const slim = rows.map((row) => ({ key: row.key, text: row.text, hash: row.hash, value: {}, bytes: row.bytes }));
        return (scanned) => snapshotCache.set(context.registry, key, { epoch: clock.epoch, revision: clock.revision, fingerprint, schema, rows: slim, window: scanned, bytes: retainedRowBytes(slim) });
      });
  } else if (requested === "aggregate") {
    const after = request.cursor?.revision ?? 0;
    const dependencies = resolvedDependencyColumns(plan, resolved);
    const tables = [...new Set([...dependencies.tables(), definition.table])].sort();
    const changes: LogChange[] = [];
    if (after < clock.revision) await context.read((db) => { readChangeRows(sqlOf(db), after, clock.revision, tables, (c) => changes.push(c)); });
    if (boundedSqlVisibility(definition, plan, resolved) || tableChangeRelevance(definition.table, plan, resolved, changes)[1]) {
      context.emit([needHashesFrame(request.id, request.path)]);
      return undefined;
    }
    const { cached } = await probeSnapshotCache(request, context, definition, plan, resolved, clock, true);
    if (cached) {
      snapshotCache.stats.hits++;
      for (const row of cached.rows) digest.add(row.hash);
      window = cached.window;
    } else {
      window = await scanAll((row) => { digest.add(row.hash); });
    }
    const prior = digest.clone();
    const upserts = new Map<string, JsonObject>();
    const deleted = new Set<string>();
    const image = (row: JsonValue): { row: JsonObject; hash: string } | undefined => {
      if (row === null || !collectionFiltersAdmit(row, request.args, definition) || !visible(plan, resolved, row)) return undefined;
      const projection = projectRow(row, definition);
      return { row: projection, hash: canonical(projection).hash };
    };
    for (const change of new CollapsedChanges(changes).table(definition.table)) {
      const old = image(change.old);
      const next = image(change.new);
      if (next) prior.remove(next.hash);
      if (old) prior.add(old.hash);
      if (old && next && old.hash !== next.hash) upserts.set(change.rowId, next.row);
      else if (!old && next) upserts.set(change.rowId, next.row);
      else if (old && !next) deleted.add(change.rowId);
    }
    if ((window.truncated && (upserts.size || deleted.size)) || request.digest !== prior.digest()) {
      context.emit([needHashesFrame(request.id, request.path)]);
      return undefined;
    }
    if (upserts.size || deleted.size || !sameCursor(request.cursor, cursor)) {
      const ids = [...upserts.keys()].sort();
      context.emit([deltaFrame(request.id, { path: request.path, cursor, upserts: ids.map((id) => upserts.get(id)!), deleted: [...deleted].sort(), digest: digest.digest(), truncated: window.truncated })]);
    }
  } else if (requested === "wholeSet") {
    const hashes = new Map<string, string>();
    const { cached } = await probeSnapshotCache(request, context, definition, plan, resolved, clock, true);
    if (cached) {
      snapshotCache.stats.hits++;
      for (const row of cached.rows) { digest.add(row.hash); hashes.set(row.key, row.hash); }
      window = cached.window;
    } else {
      window = await scanAll((row) => { digest.add(row.hash); hashes.set(row.key, row.hash); });
    }
    if (request.digest !== hashesDigest(hashes)) {
      context.emit([needHashesFrame(request.id, request.path)]);
      return undefined;
    }
  } else {
    // The client sent its keys and hashes: only rows whose hash differs, and keys SQL no longer returns.
    const upserts: JsonObject[] = [];
    const seen = new Set<string>();
    let retained = 0;
    const { cached } = await probeSnapshotCache(request, context, definition, plan, resolved, clock, true);
    if (cached) {
      snapshotCache.stats.hits++;
      for (const row of cached.rows) {
        digest.add(row.hash);
        if (request.hashes[row.key] !== row.hash) {
          upserts.push(JSON.parse(row.text) as JsonObject);
          retained += row.text.length;
        }
        seen.add(row.key);
        if (retained > MAX_SNAPSHOT_FRAME_BYTES) throw new ReplicaError("replica reconcile delta exceeds the outbound frame limit");
      }
      window = cached.window;
    } else {
      window = await scanAll((row) => {
        digest.add(row.hash);
        if (request.hashes[row.key] !== row.hash) {
          upserts.push(row.value);
          retained += row.text.length;
        }
        seen.add(row.key);
        if (retained > MAX_SNAPSHOT_FRAME_BYTES) throw new ReplicaError("replica reconcile delta exceeds the outbound frame limit");
      });
    }
    const deleted = request.keys.filter((key) => !seen.has(key));
    if (upserts.length || deleted.length || !sameCursor(request.cursor, cursor)) {
      context.emit([deltaFrame(request.id, { path: request.path, cursor, upserts, deleted, digest: digest.digest(), truncated: window.truncated })]);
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
 * A cold open: pages (or one snapshot frame) then nothing; the caller's ready
 * follows. Small windows are scanned once and kept; a window over
 * `RETAIN_BYTES` is scanned for its digest and boundary, then again to page it.
 */
async function coldSnapshot(
  request: OpenRequest, context: OpenContext, scanAll: (visit: (row: ScannedRow) => boolean | void, light?: boolean) => Promise<ReplicaWindow>,
  digest: Aggregate, cursor: Cursor, meta: (truncated: boolean) => PageMetadata,
  cached?: CachedSnapshot, store?: (rows: ScannedRow[]) => (window: ReplicaWindow) => void,
): Promise<ReplicaWindow> {
  let kept: ScannedRow[] | undefined = [];
  let keptBytes = 0;
  let window: ReplicaWindow;
  if (cached) {
    // X17d: the rows a scan admits at this revision (snapshot-cache.ts), in scan order.
    kept = cached.rows as ScannedRow[];
    for (const row of kept) digest.add(row.hash);
    window = { ...cached.window };
  } else {
    window = await scanAll((row) => {
      digest.add(row.hash);
      if (kept) {
        kept.push(row);
        keptBytes += row.text.length;
        if (keptBytes > RETAIN_BYTES) kept = undefined;
      }
    });
    if (kept && store) store(kept)({ ...window });
  }
  if (!context.paged) {
    if (!kept) throw new ReplicaError("replica snapshot exceeds the outbound frame limit; negotiate replicaSnapshotPages");
    const inline = kept.length <= INLINE_HASH_LIMIT ? new Map(kept.map((row) => [row.key, row.hash])) : undefined;
    const frame = snapshotFrame({
      id: request.id, rows: kept.map((row) => row.text), cursor, meta: meta(window.truncated),
      ...(inline ? { digest: hashesDigest(inline), hashes: inline } : {}),
    });
    if (utf8Length(frame) >= MAX_SNAPSHOT_FRAME_BYTES) throw new ReplicaError("replica snapshot exceeds the outbound frame limit; negotiate replicaSnapshotPages");
    context.emit([frame]);
    return window;
  }
  const final = digest.digest();
  const pages = new PageWriter({ id: request.id, cursor, meta: meta(window.truncated) }, final);
  if (kept) {
    for (const row of kept) pages.push(row.text);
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
