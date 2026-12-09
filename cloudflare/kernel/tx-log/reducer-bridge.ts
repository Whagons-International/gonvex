// Bridges Gonvex Reducer commits into the compact triggerless `_gonvex_tx_changes` log
// for both `"dual"` (parity soak alongside legacy triggers) and `"triggerless"` (post-cutover) modes.
// Hot-zone clean: indexed loops only, zero per-row object allocations, zero JSON parsing.

import { fnv1a } from "../codec/page";
import { TX_OP_DELETE, TX_OP_UPSERT, ensureTxLogSchema, readTxSeq } from "./schema";
import { TxWriter, type TxChange } from "./tx";

export interface TxLogCommitSummary {
  readonly seq: number;
  readonly changes: readonly TxChange[];
  readonly rowsWritten: number;
}

/** Returns true for internal runtime / SQLite bookkeeping tables excluded from change capture. */
export function isInternalTxTable(tableName: string): boolean {
  return (
    tableName.startsWith("_gonvex") ||
    tableName.startsWith("gonvex_") ||
    tableName.startsWith("sqlite_") ||
    tableName.startsWith("_cf_") ||
    tableName.startsWith("__miniflare_")
  );
}

/** Deterministic 15-bit table identifier (`1..32767`) for tables without an explicit manifest index. */
export function defaultTxTableId(tableName: string): number {
  return (fnv1a(tableName) & 0x7fff) || 1;
}

/** Maps a SQL primary key / rowid value into a dense 32-bit integer row identifier. */
export function coerceTxRowId(rawId: SqlStorageValue | undefined): number {
  if (typeof rawId === "number" && Number.isFinite(rawId)) return rawId | 0;
  if (typeof rawId === "string" && rawId.length > 0) {
    const num = Number(rawId);
    if (Number.isInteger(num) && num >= -2147483648 && num <= 2147483647) return num | 0;
    return fnv1a(rawId) & 0x7fffffff;
  }
  return 0;
}

const MAX_ROWID_BINDS = 100;

function isIntegerTxKey(rawId: SqlStorageValue | undefined): boolean {
  if (typeof rawId === "number") {
    return Number.isInteger(rawId) && rawId >= -2147483648 && rawId <= 2147483647;
  }
  if (typeof rawId === "string" && rawId.length > 0 && rawId.length <= 11) {
    const num = Number(rawId);
    return Number.isInteger(num) && num >= -2147483648 && num <= 2147483647 && String(num) === rawId;
  }
  return false;
}

function quoteSqlIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

function lookupPkColumn(storageSql: SqlStorage, tableName: string): string | null {
  const cur = storageSql.exec(
    "SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk LIMIT 1",
    tableName,
  );
  const row = cur.raw<[string]>().next().value;
  return row ? row[0] : null;
}

function fetchTextKeyRowidChunk(
  storageSql: SqlStorage,
  tableName: string,
  pkCol: string,
  keys: readonly string[],
  offset: number,
  chunkLen: number,
  out: Map<string, number>,
): void {
  let marks = "";
  const binds = new Array<SqlStorageValue>(chunkLen);
  for (let i = 0; i < chunkLen; i++) {
    if (i > 0) marks += ",";
    marks += "?";
    binds[i] = keys[offset + i]!;
  }
  try {
    const cur = storageSql.exec(
      `SELECT CAST(${quoteSqlIdent(pkCol)} AS TEXT), rowid FROM ${quoteSqlIdent(tableName)} WHERE ${quoteSqlIdent(pkCol)} IN (${marks})`,
      ...binds,
    );
    const iter = cur.raw<[string, number]>();
    for (;;) {
      const next = iter.next();
      if (next.done) break;
      out.set(next.value[0], next.value[1] | 0);
    }
  } catch {
    // WITHOUT ROWID or dropped table: fall back to deterministic hash rid.
  }
}

function resolveTextKeysToRowids(
  storageSql: SqlStorage,
  tableName: string,
  pkColHint: string | null,
  keys: readonly string[],
): Map<string, number> {
  const out = new Map<string, number>();
  if (keys.length === 0) return out;
  const pkCol = pkColHint ?? lookupPkColumn(storageSql, tableName);
  if (!pkCol) return out;
  let off = 0;
  while (off < keys.length) {
    const chunkLen = keys.length - off < MAX_ROWID_BINDS ? keys.length - off : MAX_ROWID_BINDS;
    fetchTextKeyRowidChunk(storageSql, tableName, pkCol, keys, off, chunkLen, out);
    off += chunkLen;
  }
  return out;
}

/**
 * Mirrors one legacy finalized revision from `_gonvex_sync_changes` into `_gonvex_tx_changes`
 * inside the same atomic SQLite transaction (`"dual"` mode parity soak).
 * Executes ONE `.raw()` read + batched <=100-bind `TxWriter` flush.
 */
export function mirrorRevisionToTxLog(
  sql: SqlStorage,
  revision: number,
  tableIdOf: (tableName: string) => number = defaultTxTableId,
): TxLogCommitSummary {
  ensureTxLogSchema(sql);
  const cur = sql.exec(
    "SELECT table_name, row_id, operation FROM _gonvex_sync_changes WHERE revision = ? ORDER BY ordinal",
    revision,
  );
  const stagedTables: string[] = [];
  const stagedKeys: SqlStorageValue[] = [];
  const stagedOps: (typeof TX_OP_UPSERT | typeof TX_OP_DELETE)[] = [];
  const textKeysByTable = new Map<string, string[]>();
  const textTables: string[] = [];

  const iter = cur.raw<[string, SqlStorageValue, string]>();
  for (;;) {
    const next = iter.next();
    if (next.done) break;
    const row = next.value;
    const tableName = row[0];
    if (isInternalTxTable(tableName)) continue;
    const rawId = row[1];
    const op = row[2] === "delete" ? TX_OP_DELETE : TX_OP_UPSERT;
    stagedTables.push(tableName);
    stagedKeys.push(rawId);
    stagedOps.push(op);
    if (op === TX_OP_UPSERT && typeof rawId === "string" && !isIntegerTxKey(rawId)) {
      let list = textKeysByTable.get(tableName);
      if (list === undefined) {
        list = [];
        textKeysByTable.set(tableName, list);
        textTables.push(tableName);
      }
      list.push(rawId);
    }
  }

  const resolvedRowids = new Map<string, Map<string, number>>();
  for (let t = 0; t < textTables.length; t++) {
    const tblName = textTables[t]!;
    resolvedRowids.set(tblName, resolveTextKeysToRowids(sql, tblName, null, textKeysByTable.get(tblName)!));
  }

  const tx = new TxWriter(sql);
  for (let i = 0; i < stagedTables.length; i++) {
    const tableName = stagedTables[i]!;
    const rawId = stagedKeys[i]!;
    const op = stagedOps[i]!;
    const tbl = tableIdOf(tableName);
    let rid: number;
    if (op === TX_OP_UPSERT && typeof rawId === "string") {
      const mapped = resolvedRowids.get(tableName)?.get(rawId);
      rid = mapped !== undefined ? mapped : coerceTxRowId(rawId);
    } else {
      rid = coerceTxRowId(rawId);
    }
    tx.record(tbl, rid, op, 0);
  }
  if (tx.changeCount === 0) {
    return { seq: readTxSeq(sql), changes: [], rowsWritten: 0 };
  }
  const nextSeq = readTxSeq(sql) + 1;
  const changes = tx.flush(nextSeq);
  return { seq: nextSeq, changes, rowsWritten: tx.rowsWritten };
}

function findKeyColumnIndex(columnNames: readonly string[]): number {
  for (let i = 0; i < columnNames.length; i++) {
    const name = columnNames[i]!;
    if (name === "rid" || name === "rowid" || name === "id" || name === "_id") return i;
  }
  return 0;
}

interface PendingTextWrite {
  readonly tableName: string;
  readonly pkCol: string;
  readonly keys: string[];
}

/**
 * Per-transaction triggerless change collector for `"triggerless"` mode.
 * Records mutations directly from `StorageSession` writes into an in-memory `TxWriter`
 * and flushes them once at commit in <=100-bind batches (zero SQLite triggers, zero JSON).
 */
export class TriggerlessCapture {
  private readonly writer: TxWriter;
  private syntheticCounter = 0;
  private readonly pendingTextByTable = new Map<string, PendingTextWrite>();
  private readonly pendingTextTables: string[] = [];

  constructor(
    private readonly sql: SqlStorage,
    private readonly tableIdOf: (tableName: string) => number = defaultTxTableId,
  ) {
    this.writer = new TxWriter(sql);
  }

  /** Records an explicit `(tbl, rid, op, scopeHint)` mutation directly. */
  recordExplicit(tbl: number, rid: number, op: typeof TX_OP_UPSERT | typeof TX_OP_DELETE, scopeHint = 0): void {
    this.writer.record(tbl, rid, op, scopeHint);
  }

  /** Observes one committed SQL write statement from `StorageSession`. */
  recordStatement(
    tableName: string,
    verb: "insert" | "update" | "delete",
    columnNames: readonly string[],
    rows: readonly (readonly SqlStorageValue[])[],
    rowsWritten: number,
  ): void {
    if (rowsWritten <= 0 || isInternalTxTable(tableName)) return;
    const tbl = this.tableIdOf(tableName);
    const op = verb === "delete" ? TX_OP_DELETE : TX_OP_UPSERT;
    if (rows.length > 0) {
      const keyCol = findKeyColumnIndex(columnNames);
      const keyColName = columnNames[keyCol] ?? "";
      for (let r = 0; r < rows.length; r++) {
        const rawKey = rows[r]![keyCol];
        if (
          op === TX_OP_UPSERT &&
          typeof rawKey === "string" &&
          !isIntegerTxKey(rawKey) &&
          keyColName.length > 0 &&
          keyColName !== "rid" &&
          keyColName !== "rowid"
        ) {
          let pending = this.pendingTextByTable.get(tableName);
          if (pending === undefined) {
            pending = { tableName, pkCol: keyColName, keys: [] };
            this.pendingTextByTable.set(tableName, pending);
            this.pendingTextTables.push(tableName);
          }
          pending.keys.push(rawKey);
        } else {
          this.writer.record(tbl, coerceTxRowId(rawKey), op, 0);
        }
      }
      return;
    }
    if (verb === "insert") {
      const rowidRow = this.sql.exec("SELECT last_insert_rowid()").raw<[number]>().next().value;
      const lastRid = rowidRow ? rowidRow[0] | 0 : ++this.syntheticCounter;
      this.writer.record(tbl, lastRid, op, 0);
      return;
    }
    this.writer.record(tbl, ++this.syntheticCounter, op, 0);
  }

  get changeCount(): number {
    let pending = 0;
    for (let i = 0; i < this.pendingTextTables.length; i++) {
      pending += this.pendingTextByTable.get(this.pendingTextTables[i]!)!.keys.length;
    }
    return this.writer.changeCount + pending;
  }

  /** Flushes all recorded mutations into `_gonvex_tx_changes` at the next monotonic `seq`. */
  flush(): TxLogCommitSummary {
    for (let t = 0; t < this.pendingTextTables.length; t++) {
      const entry = this.pendingTextByTable.get(this.pendingTextTables[t]!)!;
      const tbl = this.tableIdOf(entry.tableName);
      const resolved = resolveTextKeysToRowids(this.sql, entry.tableName, entry.pkCol, entry.keys);
      for (let k = 0; k < entry.keys.length; k++) {
        const key = entry.keys[k]!;
        const rid = resolved.get(key);
        this.writer.record(tbl, rid !== undefined ? rid : coerceTxRowId(key), TX_OP_UPSERT, 0);
      }
    }
    this.pendingTextByTable.clear();
    this.pendingTextTables.length = 0;

    if (this.writer.changeCount === 0) {
      return { seq: readTxSeq(this.sql), changes: [], rowsWritten: 0 };
    }
    ensureTxLogSchema(this.sql);
    const nextSeq = readTxSeq(this.sql) + 1;
    const changes = this.writer.flush(nextSeq);
    return { seq: nextSeq, changes, rowsWritten: this.writer.rowsWritten };
  }
}
