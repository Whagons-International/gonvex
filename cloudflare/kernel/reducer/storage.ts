// The Reducer's storage transaction: K01's `TenantStorage.invoke` with the
// steps Rust runs around the module (rust/crates/runtime/src/execution.rs
// 556-690, rust/crates/store/src/lib.rs 1759-1834):
//
//   open (claim the receipt) → module → store the receipt result →
//   reference flush → finalize (one revision, provenance) → deferred-FK check
//   → commit → publish.
//
// K04's `TenantModuleHost.run` calls `storage.invoke(kind, body)` itself, so
// the Reducer path hands it this subclass and arms it with the hooks of the
// next invocation (`arm`). Queries and unarmed invocations run as plain K01.
// Finalize goes through K03's `invokeCaptured`, which publishes the commit
// notice only after K01 reports the transaction committed.

import { invokeCaptured, type CaptureContext } from "../capture/invoke.ts";
import type { CommitNotice, FinalizeStats } from "../capture/finalize.ts";
import type { Provenance } from "../capture/provenance.ts";
import { TenantStorage, type InvocationKind, type InvocationResult, type StorageHandle, type StorageSession, type TenantStorageOptions } from "../storage/index";
import {
  TriggerlessCapture,
  mirrorRevisionToTxLog,
  type TxLogCommitSummary,
  type TxLogMode,
} from "../tx-log/index";

/** What the Reducer path adds to one invocation's transaction. */
export interface InvocationHooks {
  readonly provenance: Provenance;
  /** Control invitation admission in the same module transaction. */
  readonly before?: (session: StorageSession) => void;
  /**
   * After the module returned a value, before finalize; still inside the
   * transaction. `value` is the result's JSON text. Throwing (a
   * `StorageError`, so K04 reports `module database capability failed: …`)
   * rolls the invocation back.
   */
  readonly afterSuccess?: (session: StorageSession, value: string) => void;
}

export interface CommitReport {
  /** The committed revision's notice (undefined: nothing committed, or no captured change). */
  readonly notice: CommitNotice | undefined;
  readonly capture: FinalizeStats;
  readonly committed: boolean;
  /** Present when TxLog dual or triggerless mode appended compact `_gonvex_tx_changes` entries. */
  readonly txLog?: TxLogCommitSummary | undefined;
}

/** K04's invocation body result (`TenantModuleHost.run`): the engine's JSON text on success. */
function moduleValue(value: unknown): string | undefined {
  if (value && typeof value === "object" && (value as { ok?: unknown }).ok === true) {
    const text = (value as { value?: unknown }).value;
    if (typeof text === "string") return text;
  }
  return undefined;
}

export class ReducerStorage extends TenantStorage {
  private armed: InvocationHooks | undefined;
  private report: CommitReport | undefined;
  /** Optional per-tenant TxLog mode provider (unset = `"triggers"`, 100% backward compatible). */
  txLogMode?: () => TxLogMode;
  /** Optional table-name to dense table-id resolver for `_gonvex_tx_changes`. */
  txLogTableId?: (tableName: string) => number;

  constructor(storage: StorageHandle, readonly capture: CaptureContext, options: TenantStorageOptions = {}) {
    super(storage, options);
  }

  /** Hooks for the next `invoke` (the Reducer path is serialized, so "next" is exact). */
  arm(hooks: InvocationHooks): void {
    this.armed = hooks;
    this.report = undefined;
  }

  /** Drops hooks that no invocation took (K04 refused the call before opening storage). */
  disarm(): void {
    this.armed = undefined;
  }

  /** What the last armed invocation committed; cleared by `arm`. */
  takeReport(): CommitReport | undefined {
    const report = this.report;
    this.report = undefined;
    return report;
  }

  override async invoke<T>(kind: InvocationKind, body: (session: StorageSession) => Promise<T>): Promise<InvocationResult<T>> {
    const hooks = this.armed;
    this.armed = undefined;
    if (!hooks || kind !== "reducer") return super.invoke(kind, body);
    const invoker = { invoke: <U>(k: InvocationKind, b: (s: StorageSession) => Promise<U>) => super.invoke(k, b) };
    const mode = this.txLogMode?.() ?? "triggers";
    let txLog: TxLogCommitSummary | undefined;
    const triggerless = mode === "triggerless"
      ? new TriggerlessCapture(this.storage.sql, this.txLogTableId)
      : undefined;
    const captureContext: CaptureContext = mode === "triggers"
      ? { ...this.capture, reportRows: this.writeTracking !== "statements" }
      : {
          ...this.capture,
          reportRows: mode === "dual" && this.writeTracking !== "statements",
          skipFinalize: mode === "triggerless",
          afterFinalize: (_session, notice) => {
            if (mode === "dual" && notice !== undefined) {
              txLog = mirrorRevisionToTxLog(this.storage.sql, notice.revision, this.txLogTableId);
            } else if (triggerless !== undefined) {
              txLog = triggerless.flush();
            }
          },
        };
    const result = await invokeCaptured(invoker, kind, hooks.provenance, async (session) => {
      if (triggerless !== undefined) {
        session.writeObserver = (table, verb, columnNames, rows, rowsWritten) => {
          triggerless.recordStatement(table, verb, columnNames, rows, rowsWritten);
        };
      }
      try {
        hooks.before?.(session);
        const value = await body(session);
        const text = moduleValue(value);
        if (text !== undefined && session.aborted === undefined && !session.discarded) hooks.afterSuccess?.(session, text);
        return value;
      } finally {
        if (triggerless !== undefined) session.writeObserver = undefined;
      }
    }, captureContext);
    this.report = {
      notice: result.notice,
      capture: result.capture,
      committed: result.ok && result.committed,
      ...(txLog !== undefined && result.ok && result.committed ? { txLog } : {}),
    };
    return result;
  }
}
