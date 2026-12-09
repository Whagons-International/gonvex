// Alarm-driven Tenant DO checkpoint compactor (Phase 3).
// Streams each replicated table directly from DO `SqlStorageCursor.raw()` into immutable `WLP1`
// PackedPages (optionally wrapped in `F_PAGE` binary frames) and publishes them to R2 so cold
// clients can boot straight from R2/CDN with 0 Tenant DO wakes and 0 SQLite reads.

import {
  F_PAGE,
  PAGE_ROWS_MAX,
  encodeFrame,
  encodeSqlCursor,
  type PageCol,
} from "../codec/index";
import { readTxSeq } from "../tx-log/index";
import {
  CHECKPOINT_CACHE_IMMUTABLE,
  CHECKPOINT_CACHE_IMMUTABLE_PRIVATE,
  CHECKPOINT_CACHE_LATEST,
  CHECKPOINT_CONTENT_TYPE_FRAMES,
  CHECKPOINT_CONTENT_TYPE_JSON,
  CHECKPOINT_SCHEMA_VERSION,
  checkpointLatestKey,
  checkpointManifestKey,
  checkpointPageKey,
  pruneOldCheckpoints,
  serializeLatestPointer,
  serializeManifest,
  type CheckpointBucket,
  type CheckpointLatestPointer,
  type CheckpointManifest,
  type CheckpointPageRef,
  type CheckpointScope,
  type CheckpointTableManifest,
} from "./manifest";

export const CHECKPOINT_STATE_KEY = "dod/checkpoint-state";

export interface CheckpointState {
  readonly epoch: number;
  readonly lastSeq: number;
  readonly lastCompactedAtMs: number;
  readonly lastManifestKey: string | null;
  readonly totalRows: number;
  readonly totalBytes: number;
}

export interface CheckpointTableSpec {
  readonly tbl: number;
  readonly tableName: string;
  /** SQL column list starting with `rid, ver, ...` matching `cols`. */
  readonly selectColumnsSql: string;
  /** Optional SQL filter predicate without leading `WHERE` (e.g. `deleted = 0`). */
  readonly whereSql?: string;
  readonly cols: readonly PageCol[];
  /**
   * Visibility partition scope (`"public"`, `"admin"`, or `"class-<hash>"`).
   * Tables classified from `VisibilityPlan`s always carry an explicit scope.
   */
  readonly scope?: CheckpointScope;
  /** Optional in-memory row filter applied while streaming cursor rows (e.g. compiled VisibilityClass). */
  readonly filterRow?: (row: readonly SqlStorageValue[]) => boolean;
}

export interface CheckpointPartitionResult {
  readonly scope: CheckpointScope;
  readonly manifest: CheckpointManifest;
  readonly latest: CheckpointLatestPointer;
}

export interface CompactOptions {
  readonly tenantId: string;
  readonly bucket: CheckpointBucket;
  readonly tables: readonly CheckpointTableSpec[];
  readonly pageRows?: number;
  readonly nowMs?: number;
  /** Skip compaction if `currentSeq - state.lastSeq < minSeqDelta` (unless `force` is true). */
  readonly minSeqDelta?: number;
  readonly force?: boolean;
  /** Keep the newest N checkpoints in R2 and prune older runs (0 disables pruning; default 3). */
  readonly retainCheckpoints?: number;
  /** Wrap each WLP1 page in a `F_PAGE` binary frame so edge serving streams frames verbatim (default true). */
  readonly frameWrap?: boolean;
  /**
   * Default scope applied when tables omit `scope`.
   * Combined with `unscopedKeys: true`, writes legacy unscoped R2 keys tagged with `customMetadata.scope`
   * so edge serving still enforces visibility authorization.
   */
  readonly defaultScope?: CheckpointScope;
  /** Keep legacy unscoped R2 keys when all tables share `defaultScope`. */
  readonly unscopedKeys?: boolean;
}

export interface CompactResult {
  readonly skipped: boolean;
  readonly epoch: number;
  readonly seq: number;
  readonly manifest: CheckpointManifest | null;
  readonly latest: CheckpointLatestPointer | null;
  readonly rowsRead: number;
  readonly pagesUploaded: number;
  readonly bytesUploaded: number;
  readonly prunedKeys: number;
  /** Per-scope checkpoint manifests and latest pointers when tables are partitioned by visibility scope. */
  readonly partitions?: Readonly<Record<string, CheckpointPartitionResult>>;
}

export type CheckpointStorage = Pick<DurableObjectStorage, "sql" | "get" | "put">;

interface EncodedTableScan {
  readonly pages: Uint8Array[];
  readonly totalRows: number;
  readonly rowsRead: number;
}

/**
 * Scans one replicated table via `SqlStorageCursor.raw()` into WLP1 PackedPages
 * with zero per-row JS objects and zero JSON serialization.
 */
function scanTableToPages(
  sql: SqlStorage,
  spec: CheckpointTableSpec,
  pageRows: number,
): EncodedTableScan {
  const whereClause = spec.whereSql !== undefined && spec.whereSql.length > 0
    ? ` WHERE ${spec.whereSql}`
    : "";
  const cur = sql.exec(
    `SELECT ${spec.selectColumnsSql} FROM "${spec.tableName}"${whereClause} ORDER BY rid`,
  );
  return encodeSqlCursor(spec.tbl, spec.cols, cur, pageRows, spec.filterRow);
}

function putOptionsFor(
  contentType: string,
  cacheControl: string,
  scope?: CheckpointScope,
): { readonly httpMetadata: { readonly contentType: string; readonly cacheControl: string }; readonly customMetadata?: Record<string, string> } {
  const httpMetadata = { contentType, cacheControl };
  return scope === undefined ? { httpMetadata } : { httpMetadata, customMetadata: { scope } };
}

interface PartitionCompactOut {
  readonly manifest: CheckpointManifest;
  readonly latest: CheckpointLatestPointer;
  readonly manifestKey: string;
  readonly rowsRead: number;
  readonly totalRows: number;
  readonly totalPages: number;
  readonly totalBytes: number;
  readonly prunedKeys: number;
}

const DEFAULT_STATE: CheckpointState = {
  epoch: 1,
  lastSeq: 0,
  lastCompactedAtMs: 0,
  lastManifestKey: null,
  totalRows: 0,
  totalBytes: 0,
};

/**
 * Tenant DO checkpoint compactor.
 * Safe to invoke from a DO alarm or admin RPC; publishes immutable pages + manifest first
 * and swaps `latest.json` last so concurrent edge readers never observe a torn checkpoint.
 */
export class CheckpointCompactor {
  constructor(private readonly storage: CheckpointStorage) {}

  async loadState(): Promise<CheckpointState> {
    const stored = await this.storage.get<CheckpointState>(CHECKPOINT_STATE_KEY);
    if (stored === undefined || stored === null) return DEFAULT_STATE;
    return stored;
  }

  /** Increments checkpoint epoch (e.g., after a schema migration or full tenant import). */
  async bumpEpoch(): Promise<CheckpointState> {
    const cur = await this.loadState();
    const next: CheckpointState = {
      epoch: cur.epoch + 1,
      lastSeq: 0,
      lastCompactedAtMs: cur.lastCompactedAtMs,
      lastManifestKey: null,
      totalRows: 0,
      totalBytes: 0,
    };
    await this.storage.put(CHECKPOINT_STATE_KEY, next);
    return next;
  }

  async compact(options: CompactOptions): Promise<CompactResult> {
    const state = await this.loadState();
    const seq = readTxSeq(this.storage.sql);
    let rowsRead = 1; // _gonvex_tx_seq singleton read

    const minDelta = options.minSeqDelta ?? 1;
    const force = options.force ?? false;
    if (!force && state.lastManifestKey !== null && seq - state.lastSeq < minDelta) {
      return {
        skipped: true,
        epoch: state.epoch,
        seq,
        manifest: null,
        latest: null,
        rowsRead,
        pagesUploaded: 0,
        bytesUploaded: 0,
        prunedKeys: 0,
      };
    }

    const pageRows = options.pageRows ?? PAGE_ROWS_MAX;
    const frameWrap = options.frameWrap ?? true;
    const nowMs = options.nowMs ?? Date.now();
    const epoch = state.epoch;
    const retain = options.retainCheckpoints ?? 3;

    let anyExplicitScope = false;
    for (let i = 0; i < options.tables.length; i++) {
      if (options.tables[i]!.scope !== undefined) {
        anyExplicitScope = true;
        break;
      }
    }

    if (!anyExplicitScope && (options.defaultScope === undefined || options.unscopedKeys === true)) {
      const tagScope = options.defaultScope;
      const out = await this.compactPartition(
        options.tenantId,
        options.bucket,
        options.tables,
        epoch,
        seq,
        pageRows,
        frameWrap,
        nowMs,
        retain,
        undefined,
        tagScope,
      );
      rowsRead += out.rowsRead;
      const nextState: CheckpointState = {
        epoch,
        lastSeq: seq,
        lastCompactedAtMs: nowMs,
        lastManifestKey: out.manifestKey,
        totalRows: out.totalRows,
        totalBytes: out.totalBytes,
      };
      await this.storage.put(CHECKPOINT_STATE_KEY, nextState);
      return {
        skipped: false,
        epoch,
        seq,
        manifest: out.manifest,
        latest: out.latest,
        rowsRead,
        pagesUploaded: out.totalPages,
        bytesUploaded: out.totalBytes,
        prunedKeys: out.prunedKeys,
      };
    }

    // Visibility-partitioned compaction: fail-closed (any table missing scope defaults to defaultScope or "admin").
    const fallbackScope: CheckpointScope = options.defaultScope ?? "admin";
    const grouped = new Map<CheckpointScope, CheckpointTableSpec[]>();
    const scopeOrder: CheckpointScope[] = [];
    for (let i = 0; i < options.tables.length; i++) {
      const spec = options.tables[i]!;
      const scope: CheckpointScope = spec.scope ?? fallbackScope;
      let list = grouped.get(scope);
      if (list === undefined) {
        list = [];
        grouped.set(scope, list);
        scopeOrder.push(scope);
      }
      list.push(spec);
    }

    const partitions: Record<string, CheckpointPartitionResult> = {};
    let totalRows = 0;
    let totalPages = 0;
    let totalBytes = 0;
    let prunedKeys = 0;
    let primary: PartitionCompactOut | null = null;

    for (let s = 0; s < scopeOrder.length; s++) {
      const scope = scopeOrder[s]!;
      const specs = grouped.get(scope)!;
      const out = await this.compactPartition(
        options.tenantId,
        options.bucket,
        specs,
        epoch,
        seq,
        pageRows,
        frameWrap,
        nowMs,
        retain,
        scope,
        scope,
      );
      rowsRead += out.rowsRead;
      totalRows += out.totalRows;
      totalPages += out.totalPages;
      totalBytes += out.totalBytes;
      prunedKeys += out.prunedKeys;
      partitions[scope] = { scope, manifest: out.manifest, latest: out.latest };
      if (primary === null || scope === "public") primary = out;
    }

    const nextState: CheckpointState = {
      epoch,
      lastSeq: seq,
      lastCompactedAtMs: nowMs,
      lastManifestKey: primary !== null ? primary.manifestKey : state.lastManifestKey,
      totalRows,
      totalBytes,
    };
    await this.storage.put(CHECKPOINT_STATE_KEY, nextState);

    return {
      skipped: false,
      epoch,
      seq,
      manifest: primary !== null ? primary.manifest : null,
      latest: primary !== null ? primary.latest : null,
      rowsRead,
      pagesUploaded: totalPages,
      bytesUploaded: totalBytes,
      prunedKeys,
      partitions,
    };
  }

  private async compactPartition(
    tenantId: string,
    bucket: CheckpointBucket,
    tables: readonly CheckpointTableSpec[],
    epoch: number,
    seq: number,
    pageRows: number,
    frameWrap: boolean,
    nowMs: number,
    retain: number,
    keyScope: CheckpointScope | undefined,
    metaScope: CheckpointScope | undefined,
  ): Promise<PartitionCompactOut> {
    const immutableCache = metaScope !== undefined && metaScope !== "public"
      ? CHECKPOINT_CACHE_IMMUTABLE_PRIVATE
      : CHECKPOINT_CACHE_IMMUTABLE;
    const framePut = putOptionsFor(CHECKPOINT_CONTENT_TYPE_FRAMES, immutableCache, metaScope);
    const jsonPut = putOptionsFor(CHECKPOINT_CONTENT_TYPE_JSON, immutableCache, metaScope);
    const latestPut = putOptionsFor(CHECKPOINT_CONTENT_TYPE_JSON, CHECKPOINT_CACHE_LATEST, metaScope);

    const tableManifests: CheckpointTableManifest[] = [];
    let rowsRead = 0;
    let totalRows = 0;
    let totalPages = 0;
    let totalBytes = 0;

    for (let t = 0; t < tables.length; t++) {
      const spec = tables[t]!;
      const scanned = scanTableToPages(this.storage.sql, spec, pageRows);
      rowsRead += scanned.rowsRead;

      const pageRefs: CheckpointPageRef[] = [];
      let tblBytes = 0;
      let remaining = scanned.totalRows;

      for (let p = 0; p < scanned.pages.length; p++) {
        const rawPage = scanned.pages[p]!;
        const payload = frameWrap
          ? encodeFrame({ k: F_PAGE, t: spec.tbl, flags: 0, bytes: rawPage })
          : rawPage;
        const pageRowCount = remaining > pageRows ? pageRows : remaining;
        remaining -= pageRowCount;

        const key = checkpointPageKey(tenantId, epoch, seq, spec.tbl, p, keyScope);
        const putRes = await bucket.put(key, payload, framePut);
        const etag = putRes !== null ? putRes.etag : "";

        pageRefs.push({
          page: p,
          key,
          rows: pageRowCount,
          bytes: payload.length,
          etag,
        });
        tblBytes += payload.length;
        totalPages++;
      }

      tableManifests.push({
        tbl: spec.tbl,
        name: spec.tableName,
        totalRows: scanned.totalRows,
        totalBytes: tblBytes,
        pages: pageRefs,
        ...(metaScope !== undefined ? { scope: metaScope } : {}),
      });
      totalRows += scanned.totalRows;
      totalBytes += tblBytes;
    }

    const manifest: CheckpointManifest = {
      v: CHECKPOINT_SCHEMA_VERSION,
      tenantId,
      ...(metaScope !== undefined ? { scope: metaScope } : {}),
      epoch,
      seq,
      createdAtMs: nowMs,
      frameWrapped: frameWrap,
      totalRows,
      totalPages,
      totalBytes,
      tables: tableManifests,
    };

    const manifestKey = checkpointManifestKey(tenantId, epoch, seq, keyScope);
    await bucket.put(manifestKey, serializeManifest(manifest), jsonPut);

    const latest: CheckpointLatestPointer = {
      v: CHECKPOINT_SCHEMA_VERSION,
      tenantId,
      ...(metaScope !== undefined ? { scope: metaScope } : {}),
      epoch,
      seq,
      manifestKey,
      createdAtMs: nowMs,
      frameWrapped: frameWrap,
      totalRows,
      totalPages,
      totalBytes,
    };

    const latestKey = checkpointLatestKey(tenantId, keyScope);
    await bucket.put(latestKey, serializeLatestPointer(latest), latestPut);

    let prunedKeys = 0;
    if (retain > 0) {
      const pruned = await pruneOldCheckpoints(bucket, tenantId, retain, keyScope);
      prunedKeys = pruned.deletedKeys;
    }

    return {
      manifest,
      latest,
      manifestKey,
      rowsRead,
      totalRows,
      totalPages,
      totalBytes,
      prunedKeys,
    };
  }
}
