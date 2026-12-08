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
  const tx = new TxWriter(sql);
  const iter = cur.raw<[string, SqlStorageValue, string]>();
  for (;;) {
    const next = iter.next();
    if (next.done) break;
    const row = next.value;
    const tableName = row[0];
    if (isInternalTxTable(tableName)) continue;
    const tbl = tableIdOf(tableName);
    const rid = coerceTxRowId(row[1]);
    const op = row[2] === "delete" ? TX_OP_DELETE : TX_OP_UPSERT;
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
    if (name === "rid" || name === "id" || name === "rowid") return i;
  }
  return 0;
}

/**
 * Per-transaction triggerless change collector for `"triggerless"` mode.
 * Records mutations directly from `StorageSession` writes into an in-memory `TxWriter`
 * and flushes them once at commit in <=100-bind batches (zero SQLite triggers, zero JSON).
 */
export class TriggerlessCapture {
  private readonly writer: TxWriter;
  private syntheticCounter = 0;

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
      for (let r = 0; r < rows.length; r++) {
        this.writer.record(tbl, coerceTxRowId(rows[r]![keyCol]), op, 0);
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
    return this.writer.changeCount;
  }

  /** Flushes all recorded mutations into `_gonvex_tx_changes` at the next monotonic `seq`. */
  flush(): TxLogCommitSummary {
    if (this.writer.changeCount === 0) {
      return { seq: readTxSeq(this.sql), changes: [], rowsWritten: 0 };
    }
    ensureTxLogSchema(this.sql);
    const nextSeq = readTxSeq(this.sql) + 1;
    const changes = this.writer.flush(nextSeq);
    return { seq: nextSeq, changes, rowsWritten: this.writer.rowsWritten };
  }
}
