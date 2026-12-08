// Opt-in WLP1 binary WebSocket delivery encoder + hoisted O(tables) fan-out (Phase 2b).
//
// Invariants:
//   - Reads each touched table ONCE per commit via `buildBatchFanout` (O(tables) SQL, 0 per-member SQL).
//   - Encodes each visibility class ONCE into shared WLP1 binary frames (`F_PAGE` / `F_DELETE` / `F_COMMIT`)
//     and shares the exact `Uint8Array` bytes across every subscribed socket in that class that negotiated
//     `replicaPackedPages: 1`.
//   - Legacy JSON sockets (`packedPages !== true`) are untouched and continue receiving JSON frames.
//   - Hot-zone clean: indexed loops only, zero JSON encoding, zero per-socket copies.

import {
  concatFrames,
  encodeCommitFrame,
  encodeDeleteFrame,
  encodePageFrame,
} from "../codec/index";
import {
  buildBatchFanout,
  type ClassTablePayload,
  type FanoutMember,
  type FanoutStats,
  type FanoutTableSpec,
  type TxChange,
} from "../tx-log/index";

export const WLP1_DELIVERY_VERSION = 1;

/** One subscribed socket eligible for commit fan-out. */
export interface Wlp1Subscriber {
  readonly connectionId: string;
  readonly host: string;
  readonly memberId: string;
  readonly classKey: number;
  /** True only when both server (`GONVEX_PACKED_PAGES=1`) and client negotiated `replicaPackedPages: 1`. */
  readonly packedPages: boolean;
}

/** Targets on one gateway that share the exact binary buffer at `shared[classIndex]`. */
export interface Wlp1ClassTarget {
  readonly classIndex: number;
  readonly connectionIds: readonly string[];
}

/** One tenant -> gateway RPC payload carrying shared WLP1 binary frames for one commit. */
export interface Wlp1DeliveryBatch {
  readonly v: typeof WLP1_DELIVERY_VERSION;
  readonly tenantId: string;
  readonly seq: number;
  /** Shared WLP1 binary frames (`F_PAGE` + `F_DELETE` + `F_COMMIT`), encoded ONCE per visibility class. */
  readonly shared: readonly Uint8Array[];
  /** Per-class connection targets referencing `shared[classIndex]`. */
  readonly targets: readonly Wlp1ClassTarget[];
}

export interface Wlp1DeliveryReceipt {
  readonly v: typeof WLP1_DELIVERY_VERSION;
  readonly sockets: number;
  readonly skippedLegacy: number;
}

export interface Wlp1FanoutStats extends FanoutStats {
  /** Sum of unique class binary frame byte lengths encoded for this commit. */
  readonly uniqueClassBytes: number;
  /** Number of sockets addressed via WLP1 binary frames. */
  readonly packedSubscribers: number;
  /** Number of legacy JSON sockets skipped (left on the existing JSON delivery lane). */
  readonly legacySubscribers: number;
  /** Distinct gateway holders addressed (1 RPC per gateway). */
  readonly gatewaysAddressed: number;
}

export interface Wlp1BatchFanoutResult {
  /** One ready-to-send `Wlp1DeliveryBatch` per gateway host holding `packedPages` subscribers. */
  readonly byHost: ReadonlyMap<string, Wlp1DeliveryBatch>;
  /** Shared binary message bytes keyed by dense `classKey` (exact same `Uint8Array` referenced in `byHost`). */
  readonly byClassBytes: ReadonlyMap<number, Uint8Array>;
  readonly stats: Wlp1FanoutStats;
}

/**
 * Encodes one visibility class's upserted WLP1 pages, deleted rid arrays, and trailing commit
 * sequence into a single binary WebSocket message (`F_PAGE`* + `F_DELETE`* + `F_COMMIT`).
 */
export function encodeWlp1ClassFrames(
  seq: number,
  payloads: readonly ClassTablePayload[],
  commitFlags = 0,
): Uint8Array {
  const parts: Uint8Array[] = [];
  for (let i = 0; i < payloads.length; i++) {
    const entry = payloads[i]!;
    for (let p = 0; p < entry.upsertPages.length; p++) {
      parts.push(encodePageFrame(entry.tbl, entry.upsertPages[p]!, 0));
    }
    if (entry.deletedRids.length > 0) {
      parts.push(encodeDeleteFrame(entry.tbl, entry.deletedRids));
    }
  }
  parts.push(encodeCommitFrame(seq, commitFlags));
  return concatFrames(parts);
}

interface HostAccumulator {
  readonly shared: Uint8Array[];
  readonly classIndexByKey: Map<number, number>;
  readonly targets: { readonly classIndex: number; readonly connectionIds: string[] }[];
}

function createHostAccumulator(): HostAccumulator {
  return { shared: [], classIndexByKey: new Map(), targets: [] };
}

/**
 * Builds per-gateway `Wlp1DeliveryBatch` payloads for a committed batch of `TxChange`s.
 *
 * - Reads each touched table from SQLite ONCE (`O(tables)` SQL, invariant across subscriber count).
 * - Encodes each visibility class ONCE into a shared `Uint8Array` (`F_PAGE` / `F_DELETE` / `F_COMMIT`).
 * - Shares the exact `Uint8Array` reference across every `packedPages` subscriber in that class.
 * - Leaves legacy JSON subscribers (`packedPages === false`) untouched on their existing JSON path.
 */
export function buildWlp1DeliveryBatches(
  sql: SqlStorage,
  tenantId: string,
  seq: number,
  specs: ReadonlyMap<number, FanoutTableSpec>,
  changes: readonly TxChange[],
  subscribers: readonly Wlp1Subscriber[],
  commitFlags = 0,
): Wlp1BatchFanoutResult {
  const packedSubs: Wlp1Subscriber[] = [];
  const packedMembers: FanoutMember[] = [];
  let legacySubscribers = 0;

  for (let i = 0; i < subscribers.length; i++) {
    const sub = subscribers[i]!;
    if (!sub.packedPages) {
      legacySubscribers++;
      continue;
    }
    packedSubs.push(sub);
    packedMembers.push({ memberId: sub.memberId, classKey: sub.classKey });
  }

  if (packedSubs.length === 0 || changes.length === 0) {
    return {
      byHost: new Map(),
      byClassBytes: new Map(),
      stats: {
        sqlStatements: 0,
        rowsRead: 0,
        classesEncoded: 0,
        pagesEncoded: 0,
        uniqueClassBytes: 0,
        packedSubscribers: packedSubs.length,
        legacySubscribers,
        gatewaysAddressed: 0,
      },
    };
  }

  // Hoisted O(tables) batch read + once-per-visibility-class WLP1 page encoding.
  const fanout = buildBatchFanout(sql, specs, changes, packedMembers);

  // Wrap each visibility class's pages + deletes + commit ONCE into a shared binary frame message.
  const byClassBytes = new Map<number, Uint8Array>();
  let uniqueClassBytes = 0;
  const seenClassKeys: number[] = [];
  const seenClassSet = new Set<number>();
  for (let i = 0; i < packedSubs.length; i++) {
    const ck = packedSubs[i]!.classKey;
    if (!seenClassSet.has(ck)) {
      seenClassSet.add(ck);
      seenClassKeys.push(ck);
    }
  }

  for (let c = 0; c < seenClassKeys.length; c++) {
    const classKey = seenClassKeys[c]!;
    const payloads = fanout.byClass.get(classKey);
    if (!payloads || payloads.length === 0) continue;
    const bytes = encodeWlp1ClassFrames(seq, payloads, commitFlags);
    byClassBytes.set(classKey, bytes);
    uniqueClassBytes += bytes.byteLength;
  }

  // Group addressed sockets by gateway host, referencing each class's shared `Uint8Array` once per host.
  const accumulators = new Map<string, HostAccumulator>();
  const hostOrder: string[] = [];
  for (let i = 0; i < packedSubs.length; i++) {
    const sub = packedSubs[i]!;
    const bytes = byClassBytes.get(sub.classKey);
    if (bytes === undefined) continue;
    let acc = accumulators.get(sub.host);
    if (acc === undefined) {
      acc = createHostAccumulator();
      accumulators.set(sub.host, acc);
      hostOrder.push(sub.host);
    }
    let classIndex = acc.classIndexByKey.get(sub.classKey);
    if (classIndex === undefined) {
      classIndex = acc.shared.length;
      acc.classIndexByKey.set(sub.classKey, classIndex);
      acc.shared.push(bytes);
      acc.targets.push({ classIndex, connectionIds: [sub.connectionId] });
    } else {
      acc.targets[classIndex]!.connectionIds.push(sub.connectionId);
    }
  }

  const byHost = new Map<string, Wlp1DeliveryBatch>();
  for (let h = 0; h < hostOrder.length; h++) {
    const host = hostOrder[h]!;
    const acc = accumulators.get(host)!;
    byHost.set(host, {
      v: WLP1_DELIVERY_VERSION,
      tenantId,
      seq,
      shared: acc.shared,
      targets: acc.targets,
    });
  }

  return {
    byHost,
    byClassBytes,
    stats: {
      sqlStatements: fanout.stats.sqlStatements,
      rowsRead: fanout.stats.rowsRead,
      classesEncoded: fanout.stats.classesEncoded,
      pagesEncoded: fanout.stats.pagesEncoded,
      uniqueClassBytes,
      packedSubscribers: packedSubs.length,
      legacySubscribers,
      gatewaysAddressed: byHost.size,
    },
  };
}
