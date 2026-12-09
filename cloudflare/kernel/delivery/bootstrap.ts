// Single-stream sliced cohort bootstrap for Replica Collections (Cloudflare DOD #3).
//
// Solves two bottlenecks in ReplicaDeliveryEngine without breaking existing wire protocols:
//   1. Cohort coalescing (both `replica.openMany` and explicit `replica.bootstrap`):
//      Processes multiple pending opens for a connection inside ONE `StorageSession` read turn,
//      sharing ONE `_gonvex_sync_clock` read, ONE `members` visibility lookup, ONE batched
//      `acl.ensure(...)`, memoized visibility set SQL, and inline `snapshotCache` probes.
//   2. Cooperative slicing (`BOOTSTRAP_SLICE_ROWS` / `BOOTSTRAP_SLICE_BYTES`):
//      Yields back to the tenant's serial invocation queue cleanly between slices (including
//      mid-table via resumable `PausedScan` state) so interactive Reducers never starve behind
//      a large workspace bootstrap or a 10k-row task scan.
//   3. Opt-in `WLP1` binary packed table frames:
//      When a client negotiates `replicaPackedPages: 1` + `replicaBulkBootstrap: 1` and sends
//      `replica.bootstrap`, cold collections stream as compact WLP1 binary `F_PAGE` + `F_END`
//      frames on the same ordered delivery channel alongside `replica.bootstrapTable`,
//      `replica.ready`, and a trailing `replica.bootstrapComplete`.

import {
  F_END,
  PAGE_ROWS_MAX,
  concatFrames,
  encodeFrame,
  encodePage,
  encodePageFrame,
  type ColumnKind,
  type PageCol,
} from "../codec/index.ts";
import type { TenantSession } from "../session/ports.ts";
import type { RawResult, StorageSession } from "../storage/index.ts";
import type { JsonKind } from "../storage/values.ts";
import { HandleCache } from "../visibility/class.ts";
import type { JsonObject, JsonValue } from "../visibility/json.ts";
import type { VisibilityPlan } from "../visibility/plan.ts";
import { resolveMember, resolveWithParents } from "../visibility/principal.ts";
import type { ResolvedVisibility } from "../visibility/resolved.ts";
import type { VisibilityRegistry } from "../visibility/tenant.ts";
import { Aggregate, canonical, hashesDigest, utf8Length } from "./canonical.ts";
import { bounded, type ReplicaDefinition, type ReplicaModule } from "./definition.ts";
import {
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
import { CollapsedChanges, readChangeRows, readClock, type Clock, type LogChange } from "./log.ts";
import type { SocketOp } from "./protocol.ts";
import { boundedSqlVisibility, tableChangeRelevance } from "./rules.ts";
import {
  STATEMENT_ROWS,
  WindowCollector,
  pageStatement,
  scanPlan,
  scanWindow,
  type ScanPlan,
  type ScanProgress,
  type ScannedRow,
} from "./scan.ts";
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
  type PackedRows,
} from "./snapshot-cache.ts";
import { span } from "./spans.ts";
import {
  CHUNK_BYTES,
  INLINE_HASH_LIMIT,
  MAX_SNAPSHOT_FRAME_BYTES,
  PAGE_BYTES,
  PAGE_ROWS,
  PageWriter,
  RETAIN_BYTES,
  argsText,
  cacheableVisibility,
  collectWatchTables,
  cursorResumable,
  noteSchema,
  snapshotKey,
  sqlOf,
  tablesChanged,
  visibilityClassFingerprint,
  type OpenRequest,
  type Subscription,
} from "./subscription.ts";
import {
  ReplicaError,
  collectionFiltersAdmit,
  errors,
  isObject,
  projectRow,
  visible,
  type ReplicaWindow,
} from "./window.ts";

/** Default row payload byte budget per serial slice before yielding to waiting reducers. */
export const BOOTSTRAP_SLICE_BYTES = 1024 * 1024; // 1 MiB
/** Default row budget per serial slice before yielding to waiting reducers. */
export const BOOTSTRAP_SLICE_ROWS = 2000;
/** Default maximum collections completed in one serial slice. */
export const BOOTSTRAP_SLICE_MAX_OPENS = 64;

/** Per-request tracking for an explicit `replica.bootstrap` stream on a connection. */
export interface BootstrapTrack {
  readonly id: string;
  remaining: number;
  opened: number;
  errors: number;
  readonly packed: boolean;
  binaryBytes: number;
  tables: number;
  nextTableId: number;
  /** True while a gateway busy-retry still holds additional opens for this bootstrap id. */
  hasMore: boolean;
}

/** Resumable mid-table scan state kept across serial slices for large collections. */
export interface PausedScan {
  readonly request: OpenRequest;
  readonly definition: ReplicaDefinition;
  readonly plan: VisibilityPlan;
  readonly resolved: ResolvedVisibility;
  readonly scan: ScanPlan;
  clock: Clock;
  after: readonly [SqlStorageValue, SqlStorageValue] | undefined;
  readonly collector: WindowCollector;
  readonly digest: Aggregate;
  kept: ScannedRow[] | undefined;
  keptBytes: number;
  readonly watchTables: readonly string[];
  readonly cacheMeta: { readonly key: string | undefined; readonly fingerprint: string; readonly schema: number };
  readonly mode: "cold" | "aggregate" | "wholeSet" | "reconcile";
  readonly aggregateChanges?: readonly LogChange[];
  readonly hashes?: Map<string, string>;
  readonly reconcile?: { readonly upserts: JsonObject[]; readonly seen: Set<string>; retained: number };
  readonly progress: ScanProgress;
  readonly restarts: number;
  readonly packedTableId: number | undefined;
}

/** One completed open produced by `runCohortSlice`. */
export interface CompletedOpen {
  readonly request: OpenRequest;
  readonly subscription: Subscription | undefined;
  readonly ops: SocketOp[];
  readonly binary: Uint8Array[];
  readonly progress: ScanProgress;
  readonly binaryBytes: number;
  readonly packedTable: boolean;
}

/** A cold open over `RETAIN_BYTES` (4 MiB) whose Pass 1 finished and needs Pass 2 streaming. */
export interface TwoPassCold {
  readonly request: OpenRequest;
  readonly definition: ReplicaDefinition;
  readonly plan: VisibilityPlan;
  readonly resolved: ResolvedVisibility;
  readonly scan: ScanPlan;
  readonly clock: Clock;
  readonly digest: Aggregate;
  readonly window: ReplicaWindow;
  readonly progress: ScanProgress;
}

export interface CohortSliceStats {
  readonly clockReads: number;
  readonly memberReads: number;
  readonly visibilitySqlHits: number;
  readonly visibilitySqlMisses: number;
  readonly rowsScanned: number;
  readonly bytesScanned: number;
}

export type CohortSliceOutcome =
  | { readonly kind: "needsCommitDelivery" }
  | { readonly kind: "fallbackAtomic"; readonly request: OpenRequest }
  | {
      readonly kind: "slice";
      readonly clock: Clock;
      readonly completed: readonly CompletedOpen[];
      readonly paused: PausedScan | undefined;
      readonly twoPass: TwoPassCold | undefined;
      readonly stats: CohortSliceStats;
    };

export interface CohortSliceInput {
  readonly session: TenantSession;
  readonly module: ReplicaModule | undefined;
  readonly sumNegotiated: boolean;
  readonly paged: boolean;
  readonly packedBootstrap: boolean;
  readonly scope: string;
  readonly visibilityScope: string;
  readonly registry: VisibilityRegistry;
  readonly delivered: { readonly epoch: string; readonly revision: number } | undefined;
  /** Live pending queue of the connection (shifted only as opens are started/completed). */
  readonly pending: OpenRequest[];
  /** Optional paused scan carried over from the previous slice. */
  readonly paused: PausedScan | undefined;
  /** Allocates the next dense 16-bit tableId for a `replica.bootstrap` WLP1 stream. */
  readonly nextTableId: (bootstrapId: string) => number;
  readonly sliceRows?: number;
  readonly sliceBytes?: number;
  readonly sliceMaxOpens?: number;
}

const s = JSON.stringify;
const cursorText = (cursor: Cursor): string => `{"epoch":${s(cursor.epoch)},"revision":${cursor.revision}}`;

/** Metadata header frame emitted ahead of a packed WLP1 binary table stream in `replica.bootstrap`. */
export function bootstrapTableFrame(input: {
  readonly bootstrapId: string;
  readonly id: string;
  readonly path: string;
  readonly tableId: number;
  readonly table: string;
  readonly key: string;
  readonly columns: readonly string[];
  readonly colKinds: readonly ColumnKind[];
  readonly cursor: Cursor;
  readonly digest: string;
  readonly rows: number;
  readonly pages: number;
  readonly truncated: boolean;
  readonly definition: ReplicaDefinition;
  readonly scope: string;
  readonly visibilityScope: string;
}): string {
  const d = input.definition;
  return `{"type":"replica.bootstrapTable","bootstrapId":${s(input.bootstrapId)},"id":${s(input.id)},"path":${s(input.path)},`
    + `"tableId":${input.tableId},"table":${s(input.table)},"key":${s(input.key)},`
    + `"columns":${s(input.columns)},"colKinds":${s(input.colKinds)},"cursor":${cursorText(input.cursor)},`
    + `"digest":${s(input.digest)},"rows":${input.rows},"pages":${input.pages},"truncated":${input.truncated},`
    + `"maxBytes":${d.maxBytes},"maxRows":${d.maxRows},"mode":${s(d.mode)},"orderBy":${s(d.orderBy)},"orderDirection":${s(d.orderDirection)},`
    + `"scope":${s(input.scope)},"visibilityScope":${s(input.visibilityScope)}}`;
}

/** Terminal completion frame for an explicit `replica.bootstrap` request. */
export function bootstrapCompleteFrame(input: {
  readonly id: string;
  readonly cursor: Cursor;
  readonly opened: number;
  readonly errors: number;
  readonly packed: boolean;
  readonly tables: number;
  readonly binaryBytes: number;
}): string {
  return `{"type":"replica.bootstrapComplete","id":${s(input.id)},"cursor":${cursorText(input.cursor)},`
    + `"opened":${input.opened},"errors":${input.errors},"packed":${input.packed},`
    + `"tables":${input.tables},"binaryBytes":${input.binaryBytes}}`;
}

function sameParams(a: readonly unknown[], b: readonly unknown[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    const x = a[i];
    const y = b[i];
    if (x === y) continue;
    if (typeof x === "object" && x !== null && typeof y === "object" && y !== null) {
      if (JSON.stringify(x) === JSON.stringify(y)) continue;
    }
    return false;
  }
  return true;
}

function isClockQuery(statement: string): boolean {
  return statement.includes("_gonvex_sync_clock");
}

function isMemberQuery(statement: string): boolean {
  return statement.includes("FROM members WHERE account_id");
}

/**
 * Single-read-transaction memoizing adapter over `StorageSession` for visibility & clock reads.
 *
 * Inside one synchronous read-only transaction, `SELECT ... FROM _gonvex_sync_clock`,
 * `SELECT id, role, permissions FROM members WHERE account_id = $1 AND status = 'active'`,
 * and identical visibility-set SQL queries are guaranteed to return identical rows across all
 * collections in the cohort. Memoizing them eliminates O(N_collections) redundant SQL reads.
 */
export class CohortSqlMemo {
  private readonly cache = new Map<string, Array<{ readonly params: readonly unknown[]; readonly result: RawResult }>>();
  private readonly resolvedByPlan = new Map<VisibilityPlan, Map<boolean, ResolvedVisibility>>();
  clockReads = 0;
  memberReads = 0;
  hits = 0;
  misses = 0;

  constructor(private readonly session: StorageSession) {}

  get schemaGeneration(): number {
    return this.session.schemaGeneration;
  }

  catalogOf(table: string): ReturnType<StorageSession["catalogOf"]> {
    return this.session.catalogOf(table);
  }

  run(statement: string, parameters: readonly unknown[] = []): RawResult {
    let bucket = this.cache.get(statement);
    if (bucket !== undefined) {
      for (let i = 0; i < bucket.length; i++) {
        const entry = bucket[i]!;
        if (sameParams(entry.params, parameters)) {
          this.hits += 1;
          return entry.result;
        }
      }
    } else {
      bucket = [];
      this.cache.set(statement, bucket);
    }
    this.misses += 1;
    if (isClockQuery(statement)) this.clockReads += 1;
    if (isMemberQuery(statement)) this.memberReads += 1;
    const result = this.session.run(statement, parameters);
    bucket.push({ params: parameters.slice(), result });
    return result;
  }

  /** Resolves visibility for `(plan, materialize)` once per cohort snapshot and returns a fresh shell. */
  resolve(
    context: { readonly session: TenantSession; readonly module: ReplicaModule; readonly registry: VisibilityRegistry },
    definition: ReplicaDefinition,
    plan: VisibilityPlan,
    clock: Clock,
    acl: ReturnType<VisibilityRegistry["acl"]["ensure"]> | undefined,
  ): ResolvedVisibility {
    const materialize = plan.version === 2 ? true : !bounded(definition);
    let byMode = this.resolvedByPlan.get(plan);
    let cached = byMode?.get(materialize);
    if (cached === undefined) {
      const sqlView = this as unknown as StorageSession;
      if (plan.version === 2) {
        const prepared = acl ?? context.registry.acl.ensure(sqlView, context.module.visibility, [plan]);
        cached = resolveWithParents(sqlView, context.session, plan, clock.revision, context.module.visibility, prepared, undefined, {
          cache: context.registry.principals,
          clock: { epoch: clock.epoch, revision: clock.revision, retained: clock.retained },
        });
      } else {
        cached = resolveMember(sqlView, context.session, plan, clock.revision, materialize);
      }
      if (byMode === undefined) {
        byMode = new Map();
        this.resolvedByPlan.set(plan, byMode);
      }
      byMode.set(materialize, cached);
    }
    return {
      ...cached,
      sets: new Map(cached.sets),
      inherited: new Map(cached.inherited),
      indexes: new Map(cached.indexes),
    };
  }
}

function runOnePage(storage: StorageSession, stmt: { readonly sql: string; readonly parameters: unknown[] }): RawResult {
  return storage.run(stmt.sql, stmt.parameters);
}

function readClockOnce(memo: CohortSqlMemo): Clock {
  return readClock(sqlOf(memo as unknown as StorageSession));
}

function sameCursor(a: OpenRequest["cursor"], b: Cursor): boolean {
  return a !== undefined && a.epoch === b.epoch && a.revision === b.revision;
}

function validateArgs(definition: ReplicaDefinition, rawArgs: JsonValue): void {
  if (!isObject(rawArgs)) throw errors.invalidArguments();
  const filters = definition.equalFilters;
  for (let i = 0; i < filters.length; i++) {
    if (!Object.hasOwn(rawArgs, filters[i]![1])) throw errors.invalidArguments();
  }
}

function probeSnapshotCacheSync(
  storage: StorageSession,
  memo: CohortSqlMemo,
  request: OpenRequest,
  input: CohortSliceInput,
  definition: ReplicaDefinition,
  plan: VisibilityPlan,
  resolved: ResolvedVisibility,
  clock: Clock,
  readOnly: boolean,
): { readonly key: string | undefined; readonly fingerprint: string; readonly schema: number; readonly cached: CachedSnapshot | undefined; readonly why: string } {
  if (!cacheableVisibility(plan)) {
    return { key: undefined, fingerprint: "", schema: -1, cached: undefined, why: "uncacheable" };
  }
  const fingerprint = visibilityClassFingerprint(plan, resolved, bounded(definition));
  const key = snapshotKey(request, input, fingerprint, input.paged);
  if (key === undefined) return { key: undefined, fingerprint: "", schema: -1, cached: undefined, why: "uncacheable" };
  let lookupKey = key;
  let cached = snapshotCache.get(input.registry, lookupKey);
  // Warm/resumable opens and packed WLP1 bootstraps do not depend on JSON framing mode:
  // reuse an entry cached under the other framing mode if present.
  const framingAgnostic = readOnly || (input.packedBootstrap && request.bootstrapId !== undefined);
  if (framingAgnostic && !cached) {
    const altKey = snapshotKey(request, input, fingerprint, !input.paged);
    if (altKey !== undefined) {
      const alt = snapshotCache.get(input.registry, altKey);
      if (alt) {
        lookupKey = altKey;
        cached = alt;
      }
    }
  }
  if (readOnly && !cached) return { key, fingerprint, schema: -1, cached: undefined, why: "absent" };
  let why = cached ? "" : "absent";
  if (cached && cached.fingerprint !== fingerprint) {
    cached = undefined;
    why = "fingerprint";
  }
  if (cached && (cached.epoch !== clock.epoch || cached.revision < clock.retained || cached.revision > clock.revision)) {
    snapshotCache.delete(input.registry, lookupKey);
    cached = undefined;
    why = "history";
  }
  if (readOnly && !cached) return { key, fingerprint, schema: -1, cached: undefined, why };

  const schema = storage.schemaGeneration;
  const tables = collectWatchTables(plan, resolved, definition.table, true);
  const captured = input.registry.principals.capturedTables(memo as unknown as StorageSession);
  for (let i = 0; i < tables.length; i++) {
    if (!captured.has(tables[i]!)) {
      return { key: undefined, fingerprint, schema, cached: undefined, why: "uncaptured" };
    }
  }
  if (cached && cached.schema !== schema) {
    snapshotCache.delete(input.registry, lookupKey);
    return { key, fingerprint, schema, cached: undefined, why: "schema" };
  }
  if (cached && cached.revision < clock.revision) {
    if (tablesChanged(storage, cached.revision, clock.revision, tables)) {
      snapshotCache.delete(input.registry, lookupKey);
      return { key, fingerprint, schema, cached: undefined, why: "changed" };
    }
  }
  return { key, fingerprint, schema, cached, why };
}

function storeSnapshotCache(
  registry: VisibilityRegistry,
  cacheMeta: { readonly key: string | undefined; readonly fingerprint: string; readonly schema: number },
  clock: Clock,
  request: OpenRequest,
  input: CohortSliceInput,
  definition: ReplicaDefinition,
  digest: Aggregate,
  kept: readonly ScannedRow[],
  window: ReplicaWindow,
): CachedSnapshot | undefined {
  if (cacheMeta.key === undefined) return undefined;
  const cursor: Cursor = { epoch: clock.epoch, revision: clock.revision };
  const pageMeta: PageMetadata = {
    path: request.path,
    definition,
    scope: input.scope,
    visibilityScope: input.visibilityScope,
    truncated: window.truncated,
  };
  const final = digest.digest();
  const reserve = input.paged
    ? utf8Length(snapshotPage({ id: request.id, cursor, meta: pageMeta, snapshotId: "00000000-0000-0000-0000-000000000000", sequence: 9999, last: true, rows: [], digest: final })) + 1
    : 0;
  const packed = packSnapshotRows(kept, {
    paged: input.paged,
    maxPageBodyBytes: Math.max(1, PAGE_BYTES - reserve),
    pageRows: PAGE_ROWS,
    inlineHashLimit: INLINE_HASH_LIMIT,
  });
  const entry: CachedSnapshot = {
    epoch: clock.epoch,
    revision: clock.revision,
    fingerprint: cacheMeta.fingerprint,
    schema: cacheMeta.schema,
    packed: packed.packed,
    aggregate: packed.aggregate,
    wholeSetDigest: packed.wholeSetDigest,
    inlineHashesBytes: packed.inlineHashesBytes,
    pageSlices: packed.pageSlices,
    maxPageBodyBytes: packed.maxPageBodyBytes,
    window: { ...window },
    bytes: packed.bytes,
  };
  snapshotCache.set(registry, cacheMeta.key, entry);
  return entry;
}

function inferPageCols(
  columns: readonly string[],
  catalog: ReadonlyMap<string, JsonKind>,
  rows: readonly JsonObject[],
): { readonly cols: PageCol[]; readonly colKinds: ColumnKind[] } {
  const cols = new Array<PageCol>(columns.length);
  const colKinds = new Array<ColumnKind>(columns.length);
  for (let c = 0; c < columns.length; c++) {
    const name = columns[c]!;
    const declared = catalog.get(name) ?? "text";
    let kind: ColumnKind =
      declared === "boolean" ? "b"
        : declared === "integer" ? "t"
          : declared === "real" ? "f"
            : declared === "text" ? "x"
              : "j";
    // Guard against SQLite dynamic typing mismatches so encodePage never throws.
    if (kind !== "j") {
      for (let r = 0; r < rows.length; r++) {
        const val = rows[r]![name];
        if (val === null || val === undefined) continue;
        if (kind === "b" && typeof val !== "boolean" && val !== 0 && val !== 1) { kind = "j"; break; }
        if ((kind === "t" || kind === "f") && (typeof val !== "number" || !Number.isFinite(val))) { kind = "j"; break; }
        if (kind === "x" && typeof val !== "string") { kind = "j"; break; }
      }
    }
    cols[c] = { id: c + 1, k: kind };
    colKinds[c] = kind;
  }
  return { cols, colKinds };
}

function encodeWlp1Objects(
  tableId: number,
  columns: readonly string[],
  catalog: ReadonlyMap<string, JsonKind>,
  objects: readonly JsonObject[],
  revision: number,
): { readonly bytes: Uint8Array; readonly pages: number; readonly colKinds: readonly ColumnKind[] } {
  const { cols, colKinds } = inferPageCols(columns, catalog, objects);
  const ver = revision & 0x7fffffff;
  const parts: Uint8Array[] = [];
  let pageCount = 0;
  for (let start = 0; start < objects.length; start += PAGE_ROWS_MAX) {
    const end = Math.min(start + PAGE_ROWS_MAX, objects.length);
    const batch = new Array<unknown[]>(end - start);
    for (let r = start; r < end; r++) {
      const obj = objects[r]!;
      const tuple = new Array<unknown>(columns.length + 2);
      tuple[0] = r;
      tuple[1] = ver;
      for (let c = 0; c < columns.length; c++) {
        const v = obj[columns[c]!];
        tuple[c + 2] = v === undefined ? null : v;
      }
      batch[r - start] = tuple;
    }
    const pageBytes = encodePage(tableId, cols, batch);
    parts.push(encodePageFrame(tableId, pageBytes, 0));
    pageCount += 1;
  }
  parts.push(encodeFrame({ k: F_END, seq: revision }));
  return { bytes: concatFrames(parts), pages: pageCount, colKinds };
}

/**
 * Encodes a collection's admitted rows into a single WLP1 binary frame stream (`F_PAGE`* + `F_END`).
 * Returns the binary message bytes, page count, and resolved `colKinds` for the metadata header.
 */
export function encodeWlp1BootstrapTable(
  tableId: number,
  columns: readonly string[],
  catalog: ReadonlyMap<string, JsonKind>,
  rows: readonly ScannedRow[],
  revision: number,
): { readonly bytes: Uint8Array; readonly pages: number; readonly colKinds: readonly ColumnKind[] } {
  const objects = new Array<JsonObject>(rows.length);
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i]!;
    objects[i] = Object.keys(row.value).length > 0 || row.text === "{}" ? row.value : (JSON.parse(row.text) as JsonObject);
  }
  return encodeWlp1Objects(tableId, columns, catalog, objects, revision);
}

/** Encodes a binary-packed `SnapshotCache` entry's rows directly into a WLP1 binary stream. */
function encodeWlp1PackedTable(
  tableId: number,
  columns: readonly string[],
  catalog: ReadonlyMap<string, JsonKind>,
  packed: PackedRows,
  revision: number,
): { readonly bytes: Uint8Array; readonly pages: number; readonly colKinds: readonly ColumnKind[] } {
  const objects = new Array<JsonObject>(packed.count);
  for (let i = 0; i < packed.count; i++) {
    objects[i] = JSON.parse(decodeRowText(packed, i)) as JsonObject;
  }
  return encodeWlp1Objects(tableId, columns, catalog, objects, revision);
}

function finalizeCachedColdFrames(
  storage: StorageSession,
  request: OpenRequest,
  input: CohortSliceInput,
  definition: ReplicaDefinition,
  cursor: Cursor,
  digest: Aggregate,
  window: ReplicaWindow,
  cached: CachedSnapshot,
  packedTableId: number | undefined,
): { readonly ops: SocketOp[]; readonly binary: Uint8Array[]; readonly binaryBytes: number; readonly packedTable: boolean } {
  const meta: PageMetadata = {
    path: request.path,
    definition,
    scope: input.scope,
    visibilityScope: input.visibilityScope,
    truncated: window.truncated,
  };
  const finalDigest = digest.digest();
  const packed = cached.packed;

  if (packedTableId !== undefined && request.bootstrapId !== undefined) {
    const encoded = encodeWlp1PackedTable(
      packedTableId,
      definition.columns,
      storage.catalogOf(definition.table).columns,
      packed,
      cursor.revision,
    );
    const header = bootstrapTableFrame({
      bootstrapId: request.bootstrapId,
      id: request.id,
      path: request.path,
      tableId: packedTableId,
      table: definition.table,
      key: definition.key,
      columns: definition.columns,
      colKinds: encoded.colKinds,
      cursor,
      digest: finalDigest,
      rows: packed.count,
      pages: encoded.pages,
      truncated: window.truncated,
      definition,
      scope: input.scope,
      visibilityScope: input.visibilityScope,
    });
    const ops: SocketOp[] = [
      ["f", header],
      ["b", 0],
      ["f", readyFrame(request.id, cursor, finalDigest, definition, request.path, window.truncated)],
    ];
    return { ops, binary: [encoded.bytes], binaryBytes: encoded.bytes.byteLength, packedTable: true };
  }

  if (!input.paged) {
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
    return {
      ops: [["f", frame], ["f", readyFrame(request.id, cursor, finalDigest, definition, request.path, window.truncated)]],
      binary: [],
      binaryBytes: 0,
      packedTable: false,
    };
  }

  const snapshotId = crypto.randomUUID();
  const stamp = createSnapshotPageStamp(snapshotId, request.id, cursor, meta, finalDigest);
  const slices = cached.pageSlices;
  if (slices && slices.length > 0) {
    const maxSeq = slices.length - 1;
    const callerReserve = utf8Length(stampSnapshotPage(stamp, maxSeq, true, "")) + 1;
    if (cached.maxPageBodyBytes + callerReserve <= PAGE_BYTES) {
      const ops: SocketOp[] = new Array<SocketOp>(slices.length + 1);
      for (let p = 0; p < slices.length; p++) {
        ops[p] = ["f", stampSnapshotPage(stamp, p, p === maxSeq, decodePageSlice(packed, slices[p]!))];
      }
      ops[slices.length] = ["f", readyFrame(request.id, cursor, finalDigest, definition, request.path, window.truncated)];
      return { ops, binary: [], binaryBytes: 0, packedTable: false };
    }
  }

  const pages = new PageWriter({ id: request.id, cursor, meta }, finalDigest);
  for (let i = 0; i < packed.count; i++) {
    pages.push(decodeRowText(packed, i));
  }
  const pageFrames = pages.finish(finalDigest);
  const ops: SocketOp[] = new Array<SocketOp>(pageFrames.length + 1);
  for (let i = 0; i < pageFrames.length; i++) ops[i] = ["f", pageFrames[i]!];
  ops[pageFrames.length] = ["f", readyFrame(request.id, cursor, finalDigest, definition, request.path, window.truncated)];
  return { ops, binary: [], binaryBytes: 0, packedTable: false };
}

function finalizeColdFrames(
  storage: StorageSession,
  request: OpenRequest,
  input: CohortSliceInput,
  definition: ReplicaDefinition,
  cursor: Cursor,
  digest: Aggregate,
  window: ReplicaWindow,
  kept: readonly ScannedRow[],
  packedTableId: number | undefined,
): { readonly ops: SocketOp[]; readonly binary: Uint8Array[]; readonly binaryBytes: number; readonly packedTable: boolean } {
  const meta: PageMetadata = {
    path: request.path,
    definition,
    scope: input.scope,
    visibilityScope: input.visibilityScope,
    truncated: window.truncated,
  };
  const finalDigest = digest.digest();

  if (packedTableId !== undefined && request.bootstrapId !== undefined) {
    const encoded = encodeWlp1BootstrapTable(
      packedTableId,
      definition.columns,
      storage.catalogOf(definition.table).columns,
      kept,
      cursor.revision,
    );
    const header = bootstrapTableFrame({
      bootstrapId: request.bootstrapId,
      id: request.id,
      path: request.path,
      tableId: packedTableId,
      table: definition.table,
      key: definition.key,
      columns: definition.columns,
      colKinds: encoded.colKinds,
      cursor,
      digest: finalDigest,
      rows: kept.length,
      pages: encoded.pages,
      truncated: window.truncated,
      definition,
      scope: input.scope,
      visibilityScope: input.visibilityScope,
    });
    const ops: SocketOp[] = [
      ["f", header],
      ["b", 0],
      ["f", readyFrame(request.id, cursor, finalDigest, definition, request.path, window.truncated)],
    ];
    return { ops, binary: [encoded.bytes], binaryBytes: encoded.bytes.byteLength, packedTable: true };
  }

  if (!input.paged) {
    let inline: Map<string, string> | undefined;
    if (kept.length <= INLINE_HASH_LIMIT) {
      inline = new Map();
      for (let i = 0; i < kept.length; i++) {
        const row = kept[i]!;
        inline.set(row.key, row.hash);
      }
    }
    const rowTexts = new Array<string>(kept.length);
    for (let i = 0; i < kept.length; i++) rowTexts[i] = kept[i]!.text;
    const frame = snapshotFrame({
      id: request.id,
      rows: rowTexts,
      cursor,
      meta,
      ...(inline ? { digest: hashesDigest(inline), hashes: inline } : {}),
    });
    if (utf8Length(frame) >= MAX_SNAPSHOT_FRAME_BYTES) {
      throw new ReplicaError("replica snapshot exceeds the outbound frame limit; negotiate replicaSnapshotPages");
    }
    return {
      ops: [["f", frame], ["f", readyFrame(request.id, cursor, finalDigest, definition, request.path, window.truncated)]],
      binary: [],
      binaryBytes: 0,
      packedTable: false,
    };
  }

  const pages = new PageWriter({ id: request.id, cursor, meta }, finalDigest);
  for (let i = 0; i < kept.length; i++) pages.push(kept[i]!.text);
  const pageFrames = pages.finish(finalDigest);
  const ops: SocketOp[] = new Array<SocketOp>(pageFrames.length + 1);
  for (let i = 0; i < pageFrames.length; i++) ops[i] = ["f", pageFrames[i]!];
  ops[pageFrames.length] = ["f", readyFrame(request.id, cursor, finalDigest, definition, request.path, window.truncated)];
  return { ops, binary: [], binaryBytes: 0, packedTable: false };
}

function finalizeAggregateResume(
  request: OpenRequest,
  definition: ReplicaDefinition,
  plan: VisibilityPlan,
  resolved: ResolvedVisibility,
  cursor: Cursor,
  digest: Aggregate,
  window: ReplicaWindow,
  changes: readonly LogChange[],
): { readonly ops: SocketOp[]; readonly accepted: boolean } {
  const prior = digest.clone();
  const upserts = new Map<string, JsonObject>();
  const deleted = new Set<string>();
  const image = (row: JsonValue): { readonly row: JsonObject; readonly hash: string } | undefined => {
    if (row === null || !collectionFiltersAdmit(row, request.args, definition) || !visible(plan, resolved, row)) return undefined;
    const projection = projectRow(row, definition);
    return { row: projection, hash: canonical(projection).hash };
  };
  const tableChanges = new CollapsedChanges(changes).table(definition.table);
  for (let i = 0; i < tableChanges.length; i++) {
    const change = tableChanges[i]!;
    const old = image(change.old);
    const next = image(change.new);
    if (next) prior.remove(next.hash);
    if (old) prior.add(old.hash);
    if (old && next && old.hash !== next.hash) upserts.set(change.rowId, next.row);
    else if (!old && next) upserts.set(change.rowId, next.row);
    else if (old && !next) deleted.add(change.rowId);
  }
  if ((window.truncated && (upserts.size || deleted.size)) || request.digest !== prior.digest()) {
    return { ops: [["f", needHashesFrame(request.id, request.path)]], accepted: false };
  }
  const ops: SocketOp[] = [];
  if (upserts.size || deleted.size || !sameCursor(request.cursor, cursor)) {
    const ids = [...upserts.keys()].sort();
    const upsertRows = new Array<JsonObject>(ids.length);
    for (let i = 0; i < ids.length; i++) upsertRows[i] = upserts.get(ids[i]!)!;
    ops.push([
      "f",
      deltaFrame(request.id, {
        path: request.path,
        cursor,
        upserts: upsertRows,
        deleted: [...deleted].sort(),
        digest: digest.digest(),
        truncated: window.truncated,
      }),
    ]);
  }
  ops.push(["f", readyFrame(request.id, cursor, digest.digest(), definition, request.path, window.truncated)]);
  return { ops, accepted: true };
}

function finalizeWholeSetResume(
  request: OpenRequest,
  definition: ReplicaDefinition,
  cursor: Cursor,
  digest: Aggregate,
  window: ReplicaWindow,
  hashes: ReadonlyMap<string, string>,
): { readonly ops: SocketOp[]; readonly accepted: boolean } {
  if (request.digest !== hashesDigest(hashes)) {
    return { ops: [["f", needHashesFrame(request.id, request.path)]], accepted: false };
  }
  return {
    ops: [["f", readyFrame(request.id, cursor, digest.digest(), definition, request.path, window.truncated)]],
    accepted: true,
  };
}

function finalizeReconcileResume(
  request: OpenRequest,
  definition: ReplicaDefinition,
  cursor: Cursor,
  digest: Aggregate,
  window: ReplicaWindow,
  upserts: readonly JsonObject[],
  seen: ReadonlySet<string>,
): { readonly ops: SocketOp[]; readonly accepted: boolean } {
  const deleted: string[] = [];
  for (let i = 0; i < request.keys.length; i++) {
    const k = request.keys[i]!;
    if (!seen.has(k)) deleted.push(k);
  }
  const ops: SocketOp[] = [];
  if (upserts.length || deleted.length || !sameCursor(request.cursor, cursor)) {
    ops.push([
      "f",
      deltaFrame(request.id, {
        path: request.path,
        cursor,
        upserts,
        deleted,
        digest: digest.digest(),
        truncated: window.truncated,
      }),
    ]);
  }
  ops.push(["f", readyFrame(request.id, cursor, digest.digest(), definition, request.path, window.truncated)]);
  return { ops, accepted: true };
}

function makeSubscription(
  request: OpenRequest,
  definition: ReplicaDefinition,
  plan: VisibilityPlan,
  visibilityScope: string,
  cursor: Cursor,
  resolved: ResolvedVisibility,
  digest: Aggregate,
  window: ReplicaWindow,
): Subscription {
  return {
    id: request.id,
    path: request.path,
    args: request.args,
    argsText: argsText(request.args),
    definition,
    plan,
    visibilityScope,
    cursor,
    resolved,
    digest,
    window,
    mask: new HandleCache(),
  };
}

function advancePausedScan(
  storage: StorageSession,
  state: PausedScan,
  remainingRows: number,
  remainingBytes: number,
): { readonly done: boolean; readonly rows: number; readonly bytes: number } {
  let rows = 0;
  let bytes = 0;
  let done = false;
  while (!done && rows < remainingRows && bytes < remainingBytes) {
    const stmt = pageStatement(state.scan, state.after, STATEMENT_ROWS);
    const result = runOnePage(storage, stmt);
    state.progress.statements += 1;
    state.progress.rowsRead += result.rowsRead;
    const rawRows = result.rows;
    for (let i = 0; i < rawRows.length; i++) {
      const raw = rawRows[i]!;
      const text = raw[0];
      state.after = [raw[1] ?? null, raw[2] ?? null];
      const admitted = state.collector.push(typeof text === "string" ? text : String(text));
      if (!admitted) {
        done = true;
        break;
      }
      state.digest.add(admitted.hash);
      rows += 1;
      bytes += admitted.text.length;
      if (state.mode === "cold") {
        if (state.kept !== undefined) {
          state.kept.push(admitted);
          state.keptBytes += admitted.text.length;
          if (state.keptBytes > RETAIN_BYTES) state.kept = undefined;
        }
      } else if (state.mode === "wholeSet") {
        state.hashes!.set(admitted.key, admitted.hash);
      } else if (state.mode === "reconcile") {
        const rec = state.reconcile!;
        if (state.request.hashes[admitted.key] !== admitted.hash) {
          rec.upserts.push(admitted.value);
          rec.retained += admitted.text.length;
        }
        rec.seen.add(admitted.key);
        if (rec.retained > MAX_SNAPSHOT_FRAME_BYTES) {
          throw new ReplicaError("replica reconcile delta exceeds the outbound frame limit");
        }
      }
    }
    if (rawRows.length < STATEMENT_ROWS) done = true;
  }
  return { done, rows, bytes };
}

function completeScanState(
  storage: StorageSession,
  state: PausedScan,
  input: CohortSliceInput,
): { readonly completed?: CompletedOpen; readonly twoPass?: TwoPassCold } {
  const window = state.collector.finish();
  const cursor: Cursor = { epoch: state.clock.epoch, revision: state.clock.revision };
  if (state.mode === "cold") {
    if (state.kept !== undefined) {
      const stored = storeSnapshotCache(input.registry, state.cacheMeta, state.clock, state.request, input, state.definition, state.digest, state.kept, window);
      const out = state.packedTableId !== undefined || stored === undefined
        ? finalizeColdFrames(storage, state.request, input, state.definition, cursor, state.digest, window, state.kept, state.packedTableId)
        : finalizeCachedColdFrames(storage, state.request, input, state.definition, cursor, state.digest, window, stored, undefined);
      const sub = makeSubscription(state.request, state.definition, state.plan, input.visibilityScope, cursor, state.resolved, state.digest, window);
      return {
        completed: {
          request: state.request,
          subscription: sub,
          ops: out.ops,
          binary: out.binary,
          progress: state.progress,
          binaryBytes: out.binaryBytes,
          packedTable: out.packedTable,
        },
      };
    }
    if (!input.paged) {
      throw new ReplicaError("replica snapshot exceeds the outbound frame limit; negotiate replicaSnapshotPages");
    }
    return {
      twoPass: {
        request: state.request,
        definition: state.definition,
        plan: state.plan,
        resolved: state.resolved,
        scan: state.scan,
        clock: state.clock,
        digest: state.digest,
        window,
        progress: state.progress,
      },
    };
  }
  if (state.mode === "aggregate") {
    const res = finalizeAggregateResume(state.request, state.definition, state.plan, state.resolved, cursor, state.digest, window, state.aggregateChanges ?? []);
    return {
      completed: {
        request: state.request,
        subscription: res.accepted
          ? makeSubscription(state.request, state.definition, state.plan, input.visibilityScope, cursor, state.resolved, state.digest, window)
          : undefined,
        ops: res.ops,
        binary: [],
        progress: state.progress,
        binaryBytes: 0,
        packedTable: false,
      },
    };
  }
  if (state.mode === "wholeSet") {
    const res = finalizeWholeSetResume(state.request, state.definition, cursor, state.digest, window, state.hashes!);
    return {
      completed: {
        request: state.request,
        subscription: res.accepted
          ? makeSubscription(state.request, state.definition, state.plan, input.visibilityScope, cursor, state.resolved, state.digest, window)
          : undefined,
        ops: res.ops,
        binary: [],
        progress: state.progress,
        binaryBytes: 0,
        packedTable: false,
      },
    };
  }
  const rec = state.reconcile!;
  const res = finalizeReconcileResume(state.request, state.definition, cursor, state.digest, window, rec.upserts, rec.seen);
  return {
    completed: {
      request: state.request,
      subscription: makeSubscription(state.request, state.definition, state.plan, input.visibilityScope, cursor, state.resolved, state.digest, window),
      ops: res.ops,
      binary: [],
      progress: state.progress,
      binaryBytes: 0,
      packedTable: false,
    },
  };
}

/**
 * Runs ONE cooperative cohort bootstrap slice inside ONE synchronous `StorageSession` read turn.
 *
 * - Reads `_gonvex_sync_clock` ONCE for the entire slice (and checks alignment with `delivered`).
 * - Resolves the member row and shared visibility sets ONCE via `CohortSqlMemo`.
 * - Batches `acl.ensure` ONCE across all version 2 plans in the slice.
 * - Probes `snapshotCache` inline (0 extra read transactions).
 * - Processes pending opens until `sliceRows`, `sliceBytes`, or `sliceMaxOpens` is reached,
 *   saving a resumable `PausedScan` if an individual collection exceeds the slice budget.
 */
export function runCohortSlice(storage: StorageSession, input: CohortSliceInput): CohortSliceOutcome {
  const sliceRowBudget = input.sliceRows ?? BOOTSTRAP_SLICE_ROWS;
  const sliceByteBudget = input.sliceBytes ?? BOOTSTRAP_SLICE_BYTES;
  const sliceMaxOpens = input.sliceMaxOpens ?? BOOTSTRAP_SLICE_MAX_OPENS;

  noteSchema(input.registry, storage.schemaGeneration);
  const memo = new CohortSqlMemo(storage);
  const clock = readClockOnce(memo);

  // Ensure every commit up to the current clock was delivered before scanning any snapshot.
  if (
    input.delivered === undefined ||
    clock.epoch !== input.delivered.epoch ||
    clock.revision !== input.delivered.revision ||
    clock.retained > input.delivered.revision
  ) {
    return { kind: "needsCommitDelivery" };
  }

  const completed: CompletedOpen[] = [];
  let sliceRows = 0;
  let sliceBytes = 0;
  let paused = input.paused;
  let twoPass: TwoPassCold | undefined;

  // 1. Resume any paused multi-slice scan first.
  if (paused !== undefined) {
    const sameSnapshot = clock.epoch === paused.clock.epoch && clock.revision === paused.clock.revision;
    let stillValid = sameSnapshot;
    if (!sameSnapshot && clock.epoch === paused.clock.epoch && clock.retained <= paused.clock.revision) {
      stillValid = !tablesChanged(storage, paused.clock.revision, clock.revision, paused.watchTables);
    }
    if (!stillValid) {
      const request = paused.request;
      const restarts = paused.restarts;
      paused = undefined;
      if (restarts >= 1) {
        // Under continuous concurrent writes to the same table, finish this single open atomically
        // via `openReplica` so we guarantee forward progress with zero livelock.
        return { kind: "fallbackAtomic", request };
      }
      // Re-queue at head to restart cleanly once at the new clock revision.
      input.pending.unshift(request);
      // Track that this request already experienced one restart via a lightweight restart map below.
      return runCohortSliceWithRestart(storage, input, memo, clock, request, restarts + 1);
    }
    paused.clock = clock;
    const activePaused = paused;
    try {
      const step = advancePausedScan(storage, activePaused, sliceRowBudget, sliceByteBudget);
      sliceRows += step.rows;
      sliceBytes += step.bytes;
      if (step.done) {
        const finished = completeScanState(storage, activePaused, input);
        paused = undefined;
        if (finished.completed) completed.push(finished.completed);
        if (finished.twoPass) twoPass = finished.twoPass;
      }
    } catch (error) {
      if (!(error instanceof ReplicaError)) console.error("delivery: replica open failed", error);
      completed.push({
        request: activePaused.request,
        subscription: undefined,
        ops: [["f", errorFrame(activePaused.request.id, activePaused.request.path, error instanceof Error ? error.message : String(error))]],
        binary: [],
        progress: activePaused.progress,
        binaryBytes: 0,
        packedTable: false,
      });
      paused = undefined;
    }
    if (paused !== undefined || twoPass !== undefined) {
      return {
        kind: "slice",
        clock,
        completed,
        paused,
        twoPass,
        stats: {
          clockReads: memo.clockReads,
          memberReads: memo.memberReads,
          visibilitySqlHits: memo.hits,
          visibilitySqlMisses: memo.misses,
          rowsScanned: sliceRows,
          bytesScanned: sliceBytes,
        },
      };
    }
  }

  return continueCohortSlice(storage, input, memo, clock, completed, sliceRows, sliceBytes, sliceRowBudget, sliceByteBudget, sliceMaxOpens, undefined, 0);
}

function runCohortSliceWithRestart(
  storage: StorageSession,
  input: CohortSliceInput,
  memo: CohortSqlMemo,
  clock: Clock,
  restartedRequest: OpenRequest,
  restarts: number,
): CohortSliceOutcome {
  return continueCohortSlice(
    storage,
    input,
    memo,
    clock,
    [],
    0,
    0,
    input.sliceRows ?? BOOTSTRAP_SLICE_ROWS,
    input.sliceBytes ?? BOOTSTRAP_SLICE_BYTES,
    input.sliceMaxOpens ?? BOOTSTRAP_SLICE_MAX_OPENS,
    restartedRequest,
    restarts,
  );
}

function continueCohortSlice(
  storage: StorageSession,
  input: CohortSliceInput,
  memo: CohortSqlMemo,
  clock: Clock,
  completed: CompletedOpen[],
  sliceRows: number,
  sliceBytes: number,
  sliceRowBudget: number,
  sliceByteBudget: number,
  sliceMaxOpens: number,
  restartedRequest: OpenRequest | undefined,
  restartsForRequest: number,
): CohortSliceOutcome {
  const module = input.module;

  // Hoist `acl.ensure` ONCE across all version-2 plans in the candidate slice window.
  let preparedAcl: ReturnType<VisibilityRegistry["acl"]["ensure"]> | undefined;
  if (module !== undefined && input.pending.length > 0) {
    const v2Plans: VisibilityPlan[] = [];
    const seenPlans = new Set<VisibilityPlan>();
    const limit = Math.min(input.pending.length, sliceMaxOpens);
    for (let i = 0; i < limit; i++) {
      const fn = module.functions.get(input.pending[i]!.path);
      const def = fn?.kind === "query" && fn.delivery === "replica" ? fn.replica : undefined;
      const plan = def ? module.visibility.get(def.table) : undefined;
      if (plan && plan.version === 2 && !seenPlans.has(plan)) {
        seenPlans.add(plan);
        v2Plans.push(plan);
      }
    }
    if (v2Plans.length > 0) {
      preparedAcl = input.registry.acl.ensure(memo as unknown as StorageSession, module.visibility, v2Plans);
    }
  }

  let paused: PausedScan | undefined;
  let twoPass: TwoPassCold | undefined;
  const cursor: Cursor = { epoch: clock.epoch, revision: clock.revision };

  while (
    input.pending.length > 0 &&
    completed.length < sliceMaxOpens &&
    sliceRows < sliceRowBudget &&
    sliceBytes < sliceByteBudget
  ) {
    const request = input.pending.shift()!;
    const progress: ScanProgress = { statements: 0, rowsRead: 0 };
    try {
      const sum = request.digest?.startsWith("sum128-v1:") ?? false;
      if (sum && !input.sumNegotiated) throw errors.digestNotNegotiated();
      if (input.session.anonymous) throw new ReplicaError("authenticate with an active tenant before opening a Replica Collection");
      if (!module) throw errors.moduleMissing();
      const fn = module.functions.get(request.path);
      if (!fn || fn.kind !== "query" || fn.delivery !== "replica" || !fn.replica) throw errors.functionMissing(request.path);
      const definition = fn.replica;
      const plan = module.visibility.get(definition.table);
      if (!plan) throw errors.visibilityMissing(definition.table);
      validateArgs(definition, request.args);

      const resolved = memo.resolve({ session: input.session, module, registry: input.registry }, definition, plan, clock, preparedAcl);
      const resumable = cursorResumable(request.cursor, cursor, clock.retained);
      const digest = new Aggregate(sum ? "sum128-v1" : "xor1");
      const requested =
        request.digest && !request.fullIntegrity && Object.keys(request.hashes).length === 0
          ? request.digest.startsWith("xor1:") || sum
            ? "aggregate"
            : "wholeSet"
          : "reconcile";
      const usePacked = !resumable && input.packedBootstrap && request.bootstrapId !== undefined;
      const packedTableId = usePacked ? input.nextTableId(request.bootstrapId!) : undefined;

      if (!resumable) {
        const probe = probeSnapshotCacheSync(storage, memo, request, input, definition, plan, resolved, clock, false);
        if (probe.cached) snapshotCache.stats.hits += 1;
        else if (probe.key !== undefined) snapshotCache.stats.misses += 1;
        span("tenant.snapshotCache", {
          path: request.path,
          result: probe.cached ? "hit" : probe.key === undefined ? "uncacheable" : `miss:${probe.why}`,
        });
        if (probe.cached) {
          digest.restore(probe.cached.aggregate);
          sliceRows += probe.cached.packed.count;
          sliceBytes += probe.cached.packed.rowBytes.byteLength;
          const window: ReplicaWindow = { ...probe.cached.window };
          const out = finalizeCachedColdFrames(storage, request, input, definition, cursor, digest, window, probe.cached, packedTableId);
          completed.push({
            request,
            subscription: makeSubscription(request, definition, plan, input.visibilityScope, cursor, resolved, digest, window),
            ops: out.ops,
            binary: out.binary,
            progress,
            binaryBytes: out.binaryBytes,
            packedTable: out.packedTable,
          });
          continue;
        }
        const scan = scanPlan(definition, plan, resolved, request.args, storage.catalogOf(definition.table).columns);
        const state: PausedScan = {
          request,
          definition,
          plan,
          resolved,
          scan,
          clock,
          after: undefined,
          collector: new WindowCollector(definition, false),
          digest,
          kept: [],
          keptBytes: 0,
          watchTables: collectWatchTables(plan, resolved, definition.table, true),
          cacheMeta: { key: probe.key, fingerprint: probe.fingerprint, schema: probe.schema },
          mode: "cold",
          progress,
          restarts: request === restartedRequest ? restartsForRequest : 0,
          packedTableId,
        };
        const step = advancePausedScan(storage, state, Math.max(1, sliceRowBudget - sliceRows), Math.max(1, sliceByteBudget - sliceBytes));
        sliceRows += step.rows;
        sliceBytes += step.bytes;
        if (!step.done) {
          paused = state;
          break;
        }
        const finished = completeScanState(storage, state, input);
        if (finished.completed) completed.push(finished.completed);
        if (finished.twoPass) {
          twoPass = finished.twoPass;
          break;
        }
      } else if (requested === "aggregate") {
        const after = request.cursor?.revision ?? 0;
        const depTables = collectWatchTables(plan, resolved, definition.table, false);
        const changes: LogChange[] = [];
        if (after < clock.revision) {
          readChangeRows(sqlOf(storage), after, clock.revision, depTables, (c) => changes.push(c));
        }
        if (boundedSqlVisibility(definition, plan, resolved) || tableChangeRelevance(definition.table, plan, resolved, changes)[1]) {
          completed.push({
            request,
            subscription: undefined,
            ops: [["f", needHashesFrame(request.id, request.path)]],
            binary: [],
            progress,
            binaryBytes: 0,
            packedTable: false,
          });
          continue;
        }
        const probe = probeSnapshotCacheSync(storage, memo, request, input, definition, plan, resolved, clock, true);
        if (probe.cached) {
          snapshotCache.stats.hits += 1;
          digest.restore(probe.cached.aggregate);
          const window: ReplicaWindow = { ...probe.cached.window };
          const res = finalizeAggregateResume(request, definition, plan, resolved, cursor, digest, window, changes);
          completed.push({
            request,
            subscription: res.accepted ? makeSubscription(request, definition, plan, input.visibilityScope, cursor, resolved, digest, window) : undefined,
            ops: res.ops,
            binary: [],
            progress,
            binaryBytes: 0,
            packedTable: false,
          });
          continue;
        }
        const scan = scanPlan(definition, plan, resolved, request.args, storage.catalogOf(definition.table).columns);
        const state: PausedScan = {
          request,
          definition,
          plan,
          resolved,
          scan,
          clock,
          after: undefined,
          collector: new WindowCollector(definition, false),
          digest,
          kept: undefined,
          keptBytes: 0,
          watchTables: collectWatchTables(plan, resolved, definition.table, true),
          cacheMeta: { key: undefined, fingerprint: "", schema: -1 },
          mode: "aggregate",
          aggregateChanges: changes,
          progress,
          restarts: request === restartedRequest ? restartsForRequest : 0,
          packedTableId: undefined,
        };
        const step = advancePausedScan(storage, state, Math.max(1, sliceRowBudget - sliceRows), Math.max(1, sliceByteBudget - sliceBytes));
        sliceRows += step.rows;
        sliceBytes += step.bytes;
        if (!step.done) {
          paused = state;
          break;
        }
        const finished = completeScanState(storage, state, input);
        if (finished.completed) completed.push(finished.completed);
      } else if (requested === "wholeSet") {
        const probe = probeSnapshotCacheSync(storage, memo, request, input, definition, plan, resolved, clock, true);
        if (probe.cached) {
          snapshotCache.stats.hits += 1;
          digest.restore(probe.cached.aggregate);
          const currentWholeDigest = wholeSetDigestOf(probe.cached);
          const window: ReplicaWindow = { ...probe.cached.window };
          const accepted = request.digest === currentWholeDigest;
          const ops: SocketOp[] = accepted
            ? [["f", readyFrame(request.id, cursor, digest.digest(), definition, request.path, window.truncated)]]
            : [["f", needHashesFrame(request.id, request.path)]];
          completed.push({
            request,
            subscription: accepted ? makeSubscription(request, definition, plan, input.visibilityScope, cursor, resolved, digest, window) : undefined,
            ops,
            binary: [],
            progress,
            binaryBytes: 0,
            packedTable: false,
          });
          continue;
        }
        const scan = scanPlan(definition, plan, resolved, request.args, storage.catalogOf(definition.table).columns);
        const state: PausedScan = {
          request,
          definition,
          plan,
          resolved,
          scan,
          clock,
          after: undefined,
          collector: new WindowCollector(definition, false),
          digest,
          kept: undefined,
          keptBytes: 0,
          watchTables: collectWatchTables(plan, resolved, definition.table, true),
          cacheMeta: { key: undefined, fingerprint: "", schema: -1 },
          mode: "wholeSet",
          hashes: new Map(),
          progress,
          restarts: request === restartedRequest ? restartsForRequest : 0,
          packedTableId: undefined,
        };
        const step = advancePausedScan(storage, state, Math.max(1, sliceRowBudget - sliceRows), Math.max(1, sliceByteBudget - sliceBytes));
        sliceRows += step.rows;
        sliceBytes += step.bytes;
        if (!step.done) {
          paused = state;
          break;
        }
        const finished = completeScanState(storage, state, input);
        if (finished.completed) completed.push(finished.completed);
      } else {
        const probe = probeSnapshotCacheSync(storage, memo, request, input, definition, plan, resolved, clock, true);
        if (probe.cached) {
          snapshotCache.stats.hits += 1;
          digest.restore(probe.cached.aggregate);
          const packed = probe.cached.packed;
          const upsertTexts: string[] = [];
          const seen = new Set<string>();
          let retained = 0;
          for (let i = 0; i < packed.count; i++) {
            const key = decodeRowKey(packed, i);
            const hash = decodeRowHash(packed, i);
            if (request.hashes[key] !== hash) {
              const text = decodeRowText(packed, i);
              upsertTexts.push(text);
              retained += text.length;
            }
            seen.add(key);
            if (retained > MAX_SNAPSHOT_FRAME_BYTES) {
              throw new ReplicaError("replica reconcile delta exceeds the outbound frame limit");
            }
          }
          const window: ReplicaWindow = { ...probe.cached.window };
          const deleted: string[] = [];
          for (let i = 0; i < request.keys.length; i++) {
            const k = request.keys[i]!;
            if (!seen.has(k)) deleted.push(k);
          }
          const ops: SocketOp[] = [];
          if (upsertTexts.length || deleted.length || !sameCursor(request.cursor, cursor)) {
            ops.push([
              "f",
              deltaFrameRawUpserts(request.id, {
                path: request.path,
                cursor,
                upsertTexts,
                deleted,
                digest: digest.digest(),
                truncated: window.truncated,
              }),
            ]);
          }
          ops.push(["f", readyFrame(request.id, cursor, digest.digest(), definition, request.path, window.truncated)]);
          completed.push({
            request,
            subscription: makeSubscription(request, definition, plan, input.visibilityScope, cursor, resolved, digest, window),
            ops,
            binary: [],
            progress,
            binaryBytes: 0,
            packedTable: false,
          });
          continue;
        }
        const scan = scanPlan(definition, plan, resolved, request.args, storage.catalogOf(definition.table).columns);
        const state: PausedScan = {
          request,
          definition,
          plan,
          resolved,
          scan,
          clock,
          after: undefined,
          collector: new WindowCollector(definition, false),
          digest,
          kept: undefined,
          keptBytes: 0,
          watchTables: collectWatchTables(plan, resolved, definition.table, true),
          cacheMeta: { key: undefined, fingerprint: "", schema: -1 },
          mode: "reconcile",
          reconcile: { upserts: [], seen: new Set(), retained: 0 },
          progress,
          restarts: request === restartedRequest ? restartsForRequest : 0,
          packedTableId: undefined,
        };
        const step = advancePausedScan(storage, state, Math.max(1, sliceRowBudget - sliceRows), Math.max(1, sliceByteBudget - sliceBytes));
        sliceRows += step.rows;
        sliceBytes += step.bytes;
        if (!step.done) {
          paused = state;
          break;
        }
        const finished = completeScanState(storage, state, input);
        if (finished.completed) completed.push(finished.completed);
      }
    } catch (error) {
      if (!(error instanceof ReplicaError)) console.error("delivery: replica open failed", error);
      completed.push({
        request,
        subscription: undefined,
        ops: [["f", errorFrame(request.id, request.path, error instanceof Error ? error.message : String(error))]],
        binary: [],
        progress,
        binaryBytes: 0,
        packedTable: false,
      });
    }
  }

  return {
    kind: "slice",
    clock,
    completed,
    paused,
    twoPass,
    stats: {
      clockReads: memo.clockReads,
      memberReads: memo.memberReads,
      visibilitySqlHits: memo.hits,
      visibilitySqlMisses: memo.misses,
      rowsScanned: sliceRows,
      bytesScanned: sliceBytes,
    },
  };
}

/**
 * Streams Pass 2 of a cold snapshot that exceeded `RETAIN_BYTES` (4 MiB).
 * Uses the exact same `CHUNK_BYTES` + `drain` backpressure as `coldSnapshot` in `subscription.ts`.
 */
export async function finishTwoPassCold(
  twoPass: TwoPassCold,
  options: {
    readonly read: <T>(body: (db: StorageSession) => T) => Promise<T>;
    readonly scope: string;
    readonly visibilityScope: string;
    readonly emit: (frames: string[]) => void;
    readonly drain: () => Promise<void>;
  },
): Promise<Subscription> {
  const { request, definition, plan, resolved, scan, clock, digest, window, progress } = twoPass;
  const cursor: Cursor = { epoch: clock.epoch, revision: clock.revision };
  const finalDigest = digest.digest();
  const meta: PageMetadata = {
    path: request.path,
    definition,
    scope: options.scope,
    visibilityScope: options.visibilityScope,
    truncated: window.truncated,
  };
  const pages = new PageWriter({ id: request.id, cursor, meta }, finalDigest);
  let remaining = window.rows;
  await scanWindow(
    options.read,
    definition,
    scan,
    (row) => {
      if (remaining-- <= 0) return false;
      pages.push(row.text);
      const done = pages.take();
      if (done.length) options.emit(done);
      return remaining > 0;
    },
    { chunkBytes: CHUNK_BYTES, between: options.drain, light: true, progress },
  );
  const tail = pages.finish(finalDigest);
  tail.push(readyFrame(request.id, cursor, finalDigest, definition, request.path, window.truncated));
  options.emit(tail);
  return makeSubscription(request, definition, plan, options.visibilityScope, cursor, resolved, digest, window);
}
