// Replica delivery in the tenant object: per-connection subscriptions, open
// queues, the commit feed and watermarks (lib.rs socket loop 1840-2420,
// 3585-3692, 4188-4300). Placement-neutral: frames leave through a
// `DeliveryOutlet`, one ordered channel per socket holder (a gateway object by
// default, or this object's own sockets), and the holder's `SocketDelivery`
// turns them into frames or `replica.batch` envelopes.
//
// Work runs one task at a time under the tenant's invocation queue
// (`serial`), so an open's reads and a commit's reads each see one state. A
// commit is read from the change log after the delivery's own cursor; commits
// that land while a task runs coalesce into the next wake, as Rust's feed
// task does. Nothing here is written to SQLite (brief: nothing ephemeral).

import { span, spanTimingOn } from "./spans";
import { sqlTotals } from "../storage/session.ts";
import { captureRecoveryInitials, recoveryInitialCleanup, type RecoveryInitialCapture } from "./recovery-initials";
import { AuthorityAdmission, MemberAccessChangedError } from "./authority";
import { type RecoveryDelivery, type RecoveryReceipt, type ScopedSocketWork } from "./recovery";
import type { LiveQueries } from "../query/live.ts";
import type { ClientFrame } from "../session/decode.ts";
import type { Negotiated } from "../session/capabilities.ts";
import type { SocketView, TenantSession } from "../session/ports.ts";
import { memberAccessChanged, memberChecked, type MemberRow } from "../session/member-access.ts";
import type { StorageSession } from "../storage/index.ts";
import { EvalMemo } from "../visibility/class.ts";
import type { JsonValue } from "../visibility/json.ts";
import { VisibilityRegistry } from "../visibility/tenant.ts";
import type { ReplicaModule } from "./definition.ts";
import { applyTransaction, EventShare, TransactionReads, type FeedFrame } from "./feed.ts";
import { compactTransaction, deltaBody, deltaFrame, deltaTail, errorFrame, needHashesFrame, readyFrame, resetFrame, transactionFrame, watermarkFrame } from "./frames.ts";
import { CollapsedChanges, readClock, readTransactions, type FeedTransaction } from "./log.ts";
import { BUSY_FRAME_TYPE, type BusyReply, REPLICA_DELIVERY_VERSION, initialCompletion, initialDeliveryOnly, type InitialCompletion, type ReplicaDelivery, type ReplicaReceipt, type InitialRequestRef, type SocketOp, type SocketWork } from "./protocol.ts";
import type { ScanProgress } from "./scan.ts";
import { openReplica, sqlOf, type OpenRequest, type Subscription } from "./subscription.ts";
import {
  BOOTSTRAP_SLICE_BYTES,
  BOOTSTRAP_SLICE_MAX_OPENS,
  BOOTSTRAP_SLICE_ROWS,
  bootstrapCompleteFrame,
  finishTwoPassCold,
  runCohortSlice,
  type BootstrapTrack,
  type CompletedOpen,
  type PausedScan,
  type TwoPassCold,
} from "./bootstrap.ts";

/** `REPLICA_OPEN_BATCH_LIMIT`, and the legacy paged-subscription limit per socket. */
export const OPEN_BATCH_LIMIT = 256;
/** Opens waiting in one tenant object (Rust: process-wide admission, `GONVEX_REPLICA_OPEN_MAX_WAITING`). */
export const MAX_WAITING_OPENS = 4096;
/** X17: the same socket work without its watermark certificate (a reply sent ahead of its holder's backlog). */
function withoutWatermark(work: SocketWork): SocketWork {
  if (work.watermark === undefined) return work;
  const { watermark: _certificate, ...rest } = work;
  return rest;
}

/** One open request: `json_len * 2 + 1024 <= 32 MiB` (replica_open_queue.rs `MAX_BYTES`). */
export const OPEN_REQUEST_MAX_BYTES = 32 * 1024 * 1024;
/** SQL rows of a path's opens before any was measured, and how many rows make one backlog unit beyond the first. */
const DEFAULT_OPEN_ROWS = 100, ROWS_PER_UNIT = 100;

/** Payloads queued to one holder before its sockets are reset `change-feed-lagged`. */
export const MAX_QUEUED_PAYLOADS = 256;
/**
 * BUG-4: how long a backlogged holder may make no progress before its sockets are reset `change-feed-lagged`
 * (Rust's `GONVEX_WS_SEND_STALL_TIMEOUT_SECONDS`, default 30 s: a socket whose writes stop progressing). Rust defers
 * the feed per socket while it is backlogged (lib.rs `defer_feed`) and a lagging receiver resumes from the log
 * (change_feed/backlog.rs), so outbound bytes alone never reset a subscription.
 */
export const HOLDER_STALL_MS = 30_000;
/**
 * Backoff while the isolate's shared byte credits (not this holder's queue) are what is full: another tenant's
 * outlet cannot signal this object (workerd forbids I/O across objects), so it is a timer, 10 ms doubling to 1 s.
 */
const ROOM_BACKOFF_MS = [10, 1_000] as const;
/** Revisions one catch-up chunk reads (Rust's `FILL_REVISIONS`, the most one log refill re-reads). */
export const CATCHUP_REVISIONS = 16;
const backoff = (attempt: number) => Math.min(ROOM_BACKOFF_MS[1], ROOM_BACKOFF_MS[0] * 2 ** attempt);
/**
 * Characters of text in one payload (at most 3 UTF-8 bytes each, so 24 MiB): Workers RPC refuses an argument over
 * 32 MiB (0020 §6, 0022 §4.4). A larger delivery goes as several payloads, in order.
 */
export const MAX_PAYLOAD_CHARS = 8 << 20;

/** The live query id a subscribe socket view carries (the session sets it per request). */
const queryIdOf = (socket: SocketView): string => (socket as SocketView & { queryId?: string }).queryId ?? "";
const opChars = (op: SocketOp): number => op.reduce<number>((n, part) => n + (typeof part === "string" ? part.length : 8), 0);

/**
 * Splits a payload under `MAX_PAYLOAD_CHARS`: whole sockets first, then one socket's ops across consecutive parts.
 * Each part carries only the shared texts it references; the watermark, membership and a socket's `opened`/`removed`
 * ride in the last part that touches it. One op larger than the limit still goes alone (the holder refuses a frame
 * over the platform's outbound limit, 0018).
 */
export function splitPayload(payload: ReplicaDelivery, limit = MAX_PAYLOAD_CHARS): ReplicaDelivery[] {
  const opSize = (op: SocketOp) => opChars(op) + (op[0] === "i" ? payload.shared[op[1]]!.length : op[0] === "d" ? payload.shared[op[3]]!.length : op[0] === "b" ? (payload.binary?.[op[1]]?.byteLength ?? 0) : 0);
  const completionSize = (c: InitialCompletion) => c.request.id.length + c.request.path.length + c.request.kind.length + 256;
  const total = Object.values(payload.sockets).reduce((n, work) => n + work.ops.reduce((m, op) => m + opSize(op), 0) + (work.initialCompletions ?? []).reduce((m, c) => m + completionSize(c), 0) + (work.initialScope?work.initialScope.id.length+work.initialScope.path.length+256:0), 0);
  if (total <= limit) return [payload];
  type Part = { sockets: Record<string, SocketWork>; chars: number };
  const parts: Part[] = [{ sockets: {}, chars: 0 }];
  for (const [id, work] of Object.entries(payload.sockets)) {
    let current: SocketOp[] = [], start = 0;
    const completions = work.initialCompletions ?? [];
    const own = (ops: SocketOp[], from: number): SocketWork => ({ ops, ...(work.subscriptionEpoch === undefined ? {} : { subscriptionEpoch: work.subscriptionEpoch }), ...(work.initialScope?{initialScope:work.initialScope}:{}),
      initialCompletions: completions.filter(c => c.opIndex >= from && c.opIndex < from + ops.length).map(c => ({ ...c, opIndex: c.opIndex - from })) });
    for (let index = 0; index < work.ops.length; index++) {
      const op = work.ops[index]!;
      const chars = opSize(op) + completions.filter(c => c.opIndex === index).reduce((n, c) => n + completionSize(c), 0);
      let part = parts[parts.length - 1]!;
      if (part.chars + chars > limit && (part.chars > 0 || current.length)) {
        if (current.length) part.sockets[id] = own(current, start);
        parts.push((part = { sockets: {}, chars: 0 }));
        current = []; start = index;
      }
      current.push(op); part.chars += chars;
    }
    const { ops: _ops, initialCompletions: _completions, ...rest } = work;
    const final = { ...rest, ...own(current, start) };
    parts[parts.length - 1]!.sockets[id] = final;
    if(work.initialScope && (final.initialCompletions?.length!==completions.length || !completions.length)){
      for(const part of parts){const item=part.sockets[id];if(!item)continue;
        const {watermark:_watermark,...without}=item;
        part.sockets[id]={...without,ops:item.ops.filter(op=>op[0]!=="f"||!op[1].startsWith('{"type":"replica.watermark"'))};
      }
    }
  }
  return parts.map((part, index) => {
    const shared: string[] = [], at = new Map<number, number>();
    const binary: Uint8Array[] = [];
    const binAt = payload.binary ? new Int32Array(payload.binary.length).fill(-1) : undefined;
    const ref = (i: number) => { let j = at.get(i); if (j === undefined) { j = shared.length; shared.push(payload.shared[i]!); at.set(i, j); } return j; };
    const binRef = (i: number) => { let j = binAt![i]!; if (j < 0) { j = binary.length; binary.push(payload.binary![i]!); binAt![i] = j; } return j; };
    const sockets: Record<string, SocketWork> = {};
    for (const [id, work] of Object.entries(part.sockets)) sockets[id] = { ...work, ops: work.ops.map((op): SocketOp => op[0] === "i" ? ["i", ref(op[1])] : op[0] === "d" ? ["d", op[1], op[2], ref(op[3]), op[4]] : op[0] === "b" ? ["b", binRef(op[1])] : op) };
    const last = index === parts.length - 1;
    return { v: payload.v, instance: payload.instance, ...(payload.scopeFence ? { scopeFence: payload.scopeFence } : {}), shared, ...(binary.length ? { binary } : {}), sockets,
      ...(last && payload.watermark !== undefined ? { watermark: payload.watermark } : {}), ...(last && payload.membership ? { membership: payload.membership } : {}) };
  });
}

/** Where a connection's frames go: one ordered channel per holder. */
export interface DeliveryOutlet {
  /** Queues `payload` for `host` after everything queued before; resolves with the holder's receipt. */
  send(host: string, payload: ReplicaDelivery): Promise<ReplicaReceipt | undefined>;
  /** Payloads queued for `host` and not yet accepted. */
  queued(host: string): number;
  /**
   * X17: like `send`, but ahead of every payload still waiting for `host` (after the RPC in flight and after earlier
   * `sendFirst` payloads). Only a live query's initial reply uses it, without a watermark certificate.
   */
  sendFirst?(host: string, payload: ReplicaDelivery): Promise<ReplicaReceipt | undefined>;
  /** X17: whether `sendFirst` would accept `payload` now (a small payload needs no byte room). */
  admitsFirst?(host: string, payload: ReplicaDelivery): boolean;
  /** X01: holder-specific byte/count pressure; the reset still uses this engine's ordered channel. */
  backlogged?(host: string): boolean;
  /** BUG-4: whether `send` would accept `payload` now, without queueing it or tripping recovery. */
  admits?(host: string, payload: ReplicaDelivery): boolean;
  /** BUG-4b: RPCs this holder's channel has completed (a counter): the stall rule watches it from tick to tick. */
  progress?(host: string): number;
  /** BUG-4b: the holder no longer waits for room; any isolate claim it holds for a large payload ends. */
  unclaim?(host: string): void;
  /** BUG-4b: one stall tick of `host`'s isolate claim: stalled RPCs anywhere in the isolate stop holding credits. */
  claimTick?(host: string, threshold: number): boolean;
  /** BUG-4b: `host` was reset for a stall: its in-flight RPC's credits are returned now. */
  abandon?(host: string): void;
  /** X01: same ordered channel, constant-size recovery reserve; an ordinary receipt is never an ack. */
  reset?(host: string, payload: ReplicaDelivery): Promise<ReplicaReceipt | undefined>;
  /** Drops what is queued for `host` (lag), keeping order for what comes next. */
  discard(host: string): void;
  /** Resolves once everything queued for `host` was accepted. */
  idle(host: string): Promise<void>;
  /** Every holder of this tenant's sockets (a commit's watermark goes to each). */
  hosts(): Promise<string[]>;
}

interface Connection {
  readonly id: string;
  host: string;
  session: TenantSession;
  negotiated: Negotiated;
  scope: string;
  visibilityScope: string;
  /** The session epoch the tenant last saw (re-auth without preservation, discard). */
  epoch: number;
  readonly subscriptions: Map<string, Subscription>;
  readonly pending: OpenRequest[];
  inFlightHead: OpenRequest | undefined;
  pausedScan: PausedScan | undefined;
  readonly bootstraps: Map<string, BootstrapTrack>;
  readonly initials: Map<number, InitialRequestRef>;
  /** A subscription opened since the last bootstrap watermark (`opening_cohort_dirty`). */
  openingCohort: boolean;
  /** `sent_replica_revision`. */
  sentRevision: number;
  /** Stream token per subscription id (default `~<identity>`, suffixed on a collision). */
  readonly tokens: Map<string, string>;
}

export interface DeliveryOptions {
  readonly tenantId: string;
  /** Runs `fn` after every invocation already queued on the object (K07's `serial`). */
  readonly serial: <T>(fn: () => Promise<T>) => Promise<T>;
  /** One synchronous body in one Query invocation (K01). */
  readonly read: <T>(body: (db: StorageSession) => T) => Promise<T>;
  readonly module: () => ReplicaModule | undefined;
  readonly outlet: DeliveryOutlet;
  readonly registry?: VisibilityRegistry;
  /** After each committed transaction is delivered (K19 `operatorDataChanged`). */
  readonly delivered?: (revision: number) => void;
  /** K22: live queries share the commit snapshot and this ordered outlet. */
  readonly live?: LiveQueries | undefined;
  /** BUG-2: every socket event or commit that reaches the engine (the tenant keeps itself from hibernating). */
  readonly activity?: () => void;
  /** BUG-4: `HOLDER_STALL_MS` (tests shorten it). */
  readonly stallMs?: number;
  /** BUG-4b: the timers of the deferral (stall ticks, room backoff); tests drive them explicitly. */
  readonly clock?: DeliveryClock;
  /**
   * X17m: the session Member's current `members` row and the tenant's clock revision, read synchronously (one indexed
   * read). Set: a connection's first registration (or a new admission on it) is refused when the row differs from the
   * admitted Member. Unset: no attach-time check (engine unit tests that have no members table).
   */
  readonly currentMember?: (memberId: string) => { readonly row: MemberRow | undefined; readonly revision: number };
  /**
   * #554: the backlog budget in work units (`GONVEX_TENANT_BACKLOG_UNITS`). Unset or 0: off, every open is queued as
   * before. Set: a gateway that advertised `acceptsBusy` gets `BusyReply` for opens beyond the budget.
   */
  readonly backlogUnits?: number;
  /** DOD #3: cooperative slice row budget per serial turn (default `BOOTSTRAP_SLICE_ROWS`). */
  readonly bootstrapSliceRows?: number;
  /** DOD #3: cooperative slice row-byte budget per serial turn (default `BOOTSTRAP_SLICE_BYTES`). */
  readonly bootstrapSliceBytes?: number;
}

export interface DeliveryClock {
  now(): number;
  setTimeout(fn: () => void, ms: number): unknown;
  clearTimeout(handle: unknown): void;
}
const systemClock: DeliveryClock = {
  now: () => Date.now(),
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (handle) => clearTimeout(handle as ReturnType<typeof setTimeout>),
};
/**
 * BUG-4b: a holder is stalled after this many consecutive stall ticks (one every `HOLDER_STALL_MS / STALL_TICKS`)
 * that each found work on its channel and no RPC completed since the tick before. Counted in ticks, not elapsed
 * time: an isolate busy with its own work (a large commit's payload) delays the ticks too, so it cannot make a
 * moving holder look stalled.
 */
export const STALL_TICKS = 30;

export interface DeliveryStats {
  opens: number;
  commits: number;
  payloads: number;
  statements: number;
  rowsRead: number;
  resets: number;
  /** Reads of the commit feed (clock, change log, affected rows), across every connection. */
  commitStatements: number;
  commitRowsRead: number;
  recoveryInitialsOffered: number;
  recoveryInitialsOmitted: number;
  recoveryInitialFactsRejected: number;
  recoveryInitialsCleared: number;
  /**
   * X17t: initial-only work the engine built that its own protocol check refuses (`initialDeliveryOnly`). Only
   * that work's initial requests are failed; the holder is not reset.
   */
  initialInvariantFailures: number;
  /** DOD #3: cooperative cohort bootstrap slices executed. */
  bootstrapSlices: number;
  /** DOD #3: `_gonvex_sync_clock` reads executed across cohort bootstrap slices. */
  bootstrapClockReads: number;
  /** DOD #3: `members` visibility reads executed across cohort bootstrap slices. */
  bootstrapMemberReads: number;
}

const byId = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
interface HostBarrier { pending: boolean; retryAt: number; catchup: boolean; owed?: boolean }
/**
 * BUG-4: a holder whose commits are deferred. It has been sent every commit through `from`; later ones stay in the
 * change log until its channel has room. `outbox` holds payloads waiting for admission, in order: an open's last work
 * that did not fit, then catch-up chunks.
 */
interface Deferred { from: number; outbox: Array<{ payload: ReplicaDelivery; revision: number }>; waiting: boolean; attempts: number }
interface DeferredQuery { readonly socket: SocketView; readonly id: string; readonly snapshot: (db: StorageSession) => string }

/** FNV-1a 64 of path and arguments: the stream identity (any per-socket-unique token works, A.4 row 2). */
export function streamIdentity(path: string, argsText: string): string {
  let h = 0xcbf29ce484222325n;
  for (const ch of `${path}\u0000${argsText}`) {
    h ^= BigInt(ch.codePointAt(0)!);
    h = (h * 0x100000001b3n) & 0xffffffffffffffffn;
  }
  return h.toString(16).padStart(16, "0");
}

export class ReplicaDeliveryEngine {
  readonly instance = crypto.randomUUID();
  readonly registry: VisibilityRegistry;
  readonly stats: DeliveryStats = { opens: 0, commits: 0, payloads: 0, statements: 0, rowsRead: 0, resets: 0, commitStatements: 0, commitRowsRead: 0, recoveryInitialsOffered:0, recoveryInitialsOmitted:0, recoveryInitialFactsRejected:0, recoveryInitialsCleared:0, initialInvariantFailures:0, bootstrapSlices: 0, bootstrapClockReads: 0, bootstrapMemberReads: 0 };
  private readonly connections = new Map<string, Connection>();
  /** Reset fences also cover a request already in flight when its connection was dropped. */
  private readonly epochs = new Map<string, number>();
  private readonly authority = new AuthorityAdmission();
  private delivered: { epoch: string; revision: number } | undefined;
  private wanted = 0;
  private running: Promise<void> | undefined;
  /** Highest revision whose payload each holder accepted. */
  private readonly accepted = new Map<string, number>();
  private readonly recovering = new Map<string, HostBarrier>();
  private readonly fencing = new Map<string, HostBarrier>();
  private readonly deferredQueries = new Map<string, DeferredQuery[]>();
  private readonly behind = new Map<string, Deferred>();
  /** BUG-4b: stall ticks per holder (consecutive ticks with work and no completed RPC), and the completions seen. */
  private readonly watch = new Map<string, { ticks: number; seen: number }>();
  private ticker: unknown;
  private waitingOpens = 0;
  /** #554: EWMA of the SQL rows each path's opens read (the backlog cost estimate; no clock is usable in production). */
  private readonly openRows = new Map<string, number>();
  /** #554: opens refused busy (bounded counter, dev evidence). */
  busyRefusals = 0;
  private lastOpened: string | undefined;

  constructor(private readonly options: DeliveryOptions) {
    this.registry = options.registry ?? new VisibilityRegistry();
  }

  /** Bounded metadata count for explicit dev evidence, never progress authority. */
  pendingInitialCount():number {
    let count=0;for(const connection of this.connections.values())count+=connection.initials.size;
    return count;
  }

  // ---- frames from sockets ---------------------------------------------------------------

  /** `replica.open`, `replica.openMany`, `replica.bootstrap`, `replica.close` of a socket with a tenant session. Frames go out through the outlet. */
  dispatch(socket: SocketView, frame: ClientFrame): string[] | undefined {
    if (frame.type !== "replica.open" && frame.type !== "replica.openMany" && frame.type !== "replica.bootstrap" && frame.type !== "replica.close") return undefined;
    const session = socket.tenant;
    if (!session) return [];
    const connection = this.connection(socket, session);
    if (!connection) return [];
    const internalRecovery = (socket as SocketView & { queryRecovery?: boolean }).queryRecovery === true;
    // #557 review R2: a gateway's busy resend (`busyRetry`) is timer-driven, not a fresh external client event, so it
    // gets no recovery-barrier allowance (`retryBarriers`: exactly one per client frame).
    const busyRetry = (socket as SocketView & { busyRetry?: boolean }).busyRetry === true;
    if (!internalRecovery && !busyRetry) this.retryBarriers(connection.host);
    if (frame.type === "replica.close") {
      this.removePending(connection, frame.id);
      this.cancelPausedIf(connection, frame.id);
      this.remove(connection, frame.id);
      for (const [generation,ref] of connection.initials) if (ref.kind === "replica" && ref.id === frame.id) connection.initials.delete(generation);
      this.options.activity?.();
      return [];
    }
    const opens = frame.type === "replica.open" ? [frame] : frame.opens;
    const bootstrapId = frame.type === "replica.bootstrap" ? frame.id : undefined;
    // Session's real scope registration is an observation, not an opening
    // cohort, a write/progress event, or a fresh external retry allowance.
    if (internalRecovery && opens.length === 0) return [];
    const refused: SocketOp[] = [];
    const refusedCompletions: InitialCompletion[] = [];
    // #554: a gateway that understands busy gets the opens beyond the backlog budget back (it resends them later).
    const budget = this.options.backlogUnits ?? 0;
    const busyOk = budget > 0 && (socket as SocketView & { acceptsBusy?: boolean }).acceptsBusy === true && !internalRecovery;
    let backlog = busyOk ? this.backlogUnits() : 0;
    const holderFull = busyOk && (this.paused(connection.host) || this.behind.has(connection.host) || !!this.options.outlet.backlogged?.(connection.host));
    const busy: string[] = [];
    let track: BootstrapTrack | undefined;
    if (bootstrapId !== undefined) {
      track = connection.bootstraps.get(bootstrapId);
      if (!track) {
        track = {
          id: bootstrapId,
          remaining: 0,
          opened: 0,
          errors: 0,
          packed: connection.negotiated.packedPages === true && connection.negotiated.bulkBootstrap === true,
          binaryBytes: 0,
          tables: 0,
          nextTableId: 0,
          hasMore: false,
        };
        connection.bootstraps.set(bootstrapId, track);
      }
    }
    connection.openingCohort = true;
    for (const [openIndex,raw] of opens.entries()) {
      if (busyOk) {
        const units = this.openUnits(raw.path);
        // #557 review R1: with nothing queued an open is always admitted, however heavy its path's estimate.
        if (holderFull || (backlog > 0 && backlog + units > budget)) { busy.push(raw.id); continue; }
        backlog += units;
      }
      const candidate=socket.initialRequests?.[openIndex];
      const initial=candidate?.kind==="replica"&&candidate.id===raw.id&&candidate.path===raw.path&&candidate.epoch===connection.epoch?candidate:undefined;
      const request: OpenRequest = {
        id: raw.id, path: raw.path, args: raw.args as JsonValue, keys: raw.keys, hashes: raw.hashes, fullIntegrity: raw.fullIntegrity,
        ...(raw.cursor ? { cursor: raw.cursor } : {}), ...(raw.digest !== undefined ? { digest: raw.digest } : {}),
        ...(bootstrapId !== undefined ? { bootstrapId } : {}),
      };
      this.removePending(connection, request.id);
      this.cancelPausedIf(connection, request.id);
      this.remove(connection, request.id);
      for (const [generation,ref] of connection.initials) if (ref.kind === "replica" && ref.id === request.id) connection.initials.delete(generation);
      if (JSON.stringify(request).length * 2 + 1024 > OPEN_REQUEST_MAX_BYTES) {
        const op: SocketOp = ["f", errorFrame(request.id, request.path, "individual replica open request is too large")];
        const ref = initial;
        if (ref) refusedCompletions.push(initialCompletion(ref, op, refused.length)!);
        refused.push(op);
        if (track) track.errors += 1;
        continue;
      }
      if (this.waitingOpens >= MAX_WAITING_OPENS || connection.pending.length >= OPEN_BATCH_LIMIT) {
        const op: SocketOp = ["f", errorFrame(request.id, request.path, "too many pending replica opens")];
        const ref = initial;
        if (ref) refusedCompletions.push(initialCompletion(ref, op, refused.length)!);
        refused.push(op);
        if (track) track.errors += 1;
        continue;
      }
      if (initial) { (request as { initial?: InitialRequestRef }).initial = initial; connection.initials.set(initial.generation, initial); }
      connection.pending.push(request);
      this.waitingOpens += 1;
      if (track) track.remaining += 1;
    }
    if (track) track.hasMore = busy.length > 0;
    if (refused.length) this.post(connection, { ops: refused, initialCompletions: refusedCompletions });
    this.kick();
    this.options.activity?.();
    if (!busy.length) return [];
    this.busyRefusals += busy.length;
    span("tenant.busy", { refused: busy.length, backlog, budget, holderFull });
    const reply: BusyReply = { type: BUSY_FRAME_TYPE, ids: busy, retryAfterMs: Math.min(1_000, 50 * Math.ceil(Math.max(backlog, budget) / budget)) };
    return [JSON.stringify(reply)];
  }

  /** #554: one open's estimated cost in backlog units. */
  private openUnits(path: string): number {
    return 1 + (this.openRows.get(path) ?? DEFAULT_OPEN_ROWS) / ROWS_PER_UNIT;
  }

  /** #554: the queued opens' estimated cost, every connection. */
  backlogUnits(): number {
    let units = 0;
    for (const connection of this.connections.values()) for (const request of connection.pending) units += this.openUnits(request.path);
    return units;
  }

  /** Live-query-only sockets also participate in the single commit channel. */
  externalEvent(host: string): void { this.retryBarriers(host); }

  observe(socket: SocketView, notify = true): boolean {
    this.options.activity?.();
    if (socket.tenant) {
      const connection = this.connection(socket, socket.tenant);
      if (!connection) return false;
      if (notify) this.post(connection, { ops: [] });
      return true;
    }
    return false;
  }

  /** Called while the assembled tenant still owns the snapshot's invocation turn. */
  queryReply(socket: SocketView, replies: readonly string[]): void {
    const reply = this.queryWork(socket, replies);
    if (reply) this.post(reply.connection, reply.work);
  }

  /**
   * BUG-10: a live query's initial reply is never refused on a full holder channel (a refusal reset the whole holder
   * `change-feed-lagged`: every replica of the socket, 81 on -12), and nothing waits for room in the serialization turn
   * (r4617752119). The query is deferred, not its reply: a holder without room keeps only the semantic request
   * (`deferredQueries`, as a paused holder's), and the query runs again when the holder has caught up (`replayQueries`).
   * Its reply then goes through the ordinary immediate path, so its certificate and initial completions are the
   * ordinary ones, and no materialized snapshot is retained. A reply computed here that does not fit is dropped and its
   * live query uninstalled (no catch-up may answer for it); the request is kept for the replay. False: not sent.
   */
  private async runQuery(socket: SocketView, snapshot: (db: StorageSession) => string): Promise<boolean> {
    const replies = await this.options.read((db) => [snapshot(db)]);
    const reply = this.queryWork(socket, replies);
    if (!reply) return true;
    const { connection } = reply, host = connection.host, outlet = this.options.outlet;
    // X17: a holder with a backlog (a first load's snapshot pages, or commits deferred while it is behind) gets this
    // reply ahead of that backlog, as Rust's socket loop lets a query result overtake the remaining pages. The client
    // is waiting on it (a grid's first window waited 1-3 s behind a 40-55 replica cohort on -12). It then carries no
    // watermark: a certificate goes only with the replica commits it certifies, in order.
    // Never ahead of a query this connection already kept: its replies keep request order (reused ids, generations).
    const first = !!outlet.sendFirst && (this.behind.has(host) || outlet.queued(host) > 0) && !this.deferredQueries.get(connection.id)?.length;
    const work = first ? withoutWatermark(reply.work) : reply.work;
    const admits = first && outlet.admitsFirst ? outlet.admitsFirst.bind(outlet) : outlet.admits?.bind(outlet);
    if (admits && !splitPayload(this.socketPayload(connection, work)).every((part) => admits(host, part))) {
      this.options.live?.unsubscribe(connection.id, queryIdOf(socket));
      if (!this.behind.has(host)) this.defer(host, this.delivered?.revision ?? 0);
      return false;
    }
    if (first) void this.sendOne(host, this.socketPayload(connection, work), 0, false, true);
    else this.post(connection, work);
    return true;
  }

  /** Keeps a subscribe request (never its result) for `host`'s replay, after any already kept for the connection. */
  private keepQuery(socket: SocketView, snapshot: (db: StorageSession) => string, front = false): void {
    const pending = this.deferredQueries.get(socket.connectionId) ?? [];
    const query = { socket, id: queryIdOf(socket), snapshot };
    if (front) pending.unshift(query); else pending.push(query);
    this.deferredQueries.set(socket.connectionId, pending);
  }

  /**
   * The holder caught up: its kept queries run in request order, each answered as an immediate subscribe. One that
   * still finds no room defers the holder again and keeps its place (and the rest stay behind it).
   */
  private async replayQueries(host: string): Promise<void> {
    for (const [id, queries] of [...this.deferredQueries]) {
      const own = queries.filter((query) => query.socket.host === host);
      if (!own.length) continue;
      this.deferredQueries.set(id, queries.filter((query) => query.socket.host !== host));
      for (let index = 0; index < own.length; index++) {
        const query = own[index]!;
        if ((query.socket.subscriptionEpoch ?? 0) !== (this.epochs.get(id) ?? 0) || !this.connections.has(id)) continue;
        if (this.behind.has(host) || this.paused(host) || !(await this.runQuery(query.socket, query.snapshot))) {
          for (const rest of own.slice(index).reverse()) this.keepQuery(rest.socket, rest.snapshot, true);
          break;
        }
      }
      if (!this.deferredQueries.get(id)?.length) this.deferredQueries.delete(id);
      this.options.activity?.();
    }
  }

  private queryWork(socket: SocketView, replies: readonly string[]): { connection: Connection; work: SocketWork } | undefined {
    if (!socket.tenant) return undefined;
    const connection = this.connection(socket, socket.tenant);
    if (!connection) return undefined;
    const computed = this.options.live?.computedRevisions(connection.id) ?? [];
    const initial = socket.initialRequests?.find(ref => ref.kind === "query" && ref.epoch === connection.epoch);
    const ops = replies.map((text): SocketOp => ["f", text]);
    const initialCompletions = initial ? ops.flatMap((op, index) => { const c = initialCompletion(initial, op, index); return c ? [c] : []; }) : [];
    // BUG-4: a deferred holder's watermark comes with its catch-up, never ahead of the replica commits it owes.
    const certify = computed.length && initialCompletions.some(c=>c.outcome==="accepted") && !this.behind.has(connection.host);
    return { connection, work: { ops, initialCompletions, ...(initial?{initialScope:initial}:{}), ...(certify ? { watermark: Math.min(...computed) } : {}) } };
  }

  /** Initial LQ snapshots and their enqueue share the reducer/commit serialization turn. */
  querySubscribe(socket: SocketView, snapshot: (db: StorageSession) => string, recovery = false): Promise<string[]> {
    // BUG-2: the snapshot installs the live query; arm/extend the keep-alive only after it is held.
    const queued = Date.now();
    return this.options.serial(async () => {
      const started = Date.now();
      try { return await this.subscribeQuery(socket, snapshot, recovery); }
      finally {
        this.options.activity?.();
        // X17: time-only (no ids): the serial wait, the run, and whether the reply went out or was kept for a replay.
        if (spanTimingOn()) {
        const kept = (this.deferredQueries.get(socket.connectionId) ?? []).some((q) => q.socket === socket);
        span("tenant.query", { waitMs: started - queued, runMs: Date.now() - started, kept, behind: this.behind.has(socket.host), queuedAhead: this.options.outlet.queued(socket.host), recovery });
        }
      }
    });
  }

  private subscribeQuery(socket: SocketView, snapshot: (db: StorageSession) => string, recovery: boolean): Promise<string[]> {
    return (async () => {
      if (socket.tenant && !this.observe(socket, false)) throw new Error("stale tenant subscription scope");
      const connection = this.connections.get(socket.connectionId);
      for (const initial of socket.initialRequests ?? []) if (connection && initial.epoch === connection.epoch) connection.initials.set(initial.generation, initial);
      if (!recovery) this.retryBarriers(socket.host);
      if (!recovery && this.paused(socket.host)) {
        const pending = this.deferredQueries.get(socket.connectionId) ?? [];
        // This stores only the semantic request/plan, never a retained row result.
        pending.push({ socket, id: (socket as SocketView & { queryId?: string }).queryId ?? "", snapshot });
        this.deferredQueries.set(socket.connectionId, pending);
        return [];
      }
      if (recovery) return this.options.read((db) => [snapshot(db)]);
      // The snapshot joins at the delivered clock (as an open's does): no commit before it is owed to this socket.
      await this.deliverCommits();
      // A holder without room keeps the request, in order behind any it already keeps (BUG-10).
      // X17: with a priority lane a holder that is behind still gets the reply now (ahead of its backlog, see runQuery).
      if ((this.behind.has(socket.host) && (!this.options.outlet.sendFirst || this.deferredQueries.get(socket.connectionId)?.length)) || !(await this.runQuery(socket, snapshot))) this.keepQuery(socket, snapshot);
      return [];
    })();
  }

  queryUnsubscribe(socket: SocketView, id: string): boolean {
    if ((socket.subscriptionEpoch ?? 0) < (this.epochs.get(socket.connectionId) ?? 0)) return false;
    const pending = this.deferredQueries.get(socket.connectionId);
    if (pending) {
      const rest = pending.filter((query) => query.id !== id);
      if (rest.length) this.deferredQueries.set(socket.connectionId, rest);
      else this.deferredQueries.delete(socket.connectionId);
    }
    this.options.live?.unsubscribe(socket.connectionId, id);
    const connection = this.connections.get(socket.connectionId);
    for (const [generation,ref] of connection?.initials ?? []) if (ref.kind === "query" && ref.id === id) connection!.initials.delete(generation);
    this.options.activity?.();
    return true;
  }

  /** The socket's session changed (re-auth without preservation, discard, close): its subscriptions go. */
  reset(connectionId: string, epoch: number): void {
    if (Number.isSafeInteger(epoch) && epoch < (this.epochs.get(connectionId) ?? 0)) return;
    if (!Number.isSafeInteger(epoch) || epoch < 0) throw new Error("invalid tenant subscription epoch");
    this.authority.set(connectionId, 1024 + connectionId.length * 8);
    this.epochs.set(connectionId, epoch);
    this.deferredQueries.delete(connectionId);
    const connection = this.connections.get(connectionId);
    if (!connection || epoch < connection.epoch) return;
    this.options.live?.clear(connectionId);
    this.drop(connection);
    this.accepted.delete(connectionId);
    this.connections.delete(connectionId);
    this.options.activity?.();
  }

  /**
   * K07's own-membership hand-off (lib.rs `membership_changed_frames`), on the same ordered channel as the commits
   * (0048 §1a): the holder discards the Member's sessions and sends `auth.error membership-changed`, then the watermark.
   */
  membershipChanged(host: string, memberId: string, revision: number): void {
    for (const connection of [...this.connections.values()]) {
      if (connection.session.member.id !== memberId || revision <= connection.session.admissionRevision) continue;
      this.drop(connection);
      this.connections.delete(connection.id);
    }
    void this.sendOne(host, this.payload([], {}, undefined, { revision, members: [memberId], accounts: [] }), 0, true); // membership-only (#543 re-review)
  }

  /** K07's call watermark rule: undefined without subscriptions, else the revision this socket's holder accepted. */
  subscriptionFloor(socket: SocketView): number | undefined {
    const connection = this.connections.get(socket.connectionId);
    if (connection && connection.epoch !== (socket.subscriptionEpoch ?? 0)) return undefined;
    if (!connection) return undefined;
    // Recovery cleared the old subscriptions; their absence cannot bypass an
    // unresolved holder barrier or certify a quiet writer's revision.
    if (this.recovering.has(connection.host) || this.fencing.has(connection.host)) return 0;
    if (!connection.subscriptions.size && !connection.pending.length && !connection.inFlightHead && !connection.pausedScan && !connection.bootstraps.size && !connection.initials.size && !this.options.live?.subscriptionIds(connection.id).length) return undefined;
    return Math.min(this.accepted.get(connection.id) ?? 0, ...(this.options.live?.computedRevisions(connection.id) ?? []));
  }

  /** BUG-2: true while any socket has a subscription, a pending open or a live query here (state only memory holds). */
  holdsSubscriptions(): boolean {
    for (const queries of this.deferredQueries.values()) if (queries.length) return true;
    for (const connection of this.connections.values()) {
      if (connection.subscriptions.size || connection.pending.length || connection.inFlightHead || connection.pausedScan || connection.bootstraps.size || connection.initials.size) return true;
      if (this.options.live?.subscriptionIds(connection.id).length) return true;
    }
    return false;
  }

  /** Subscriptions of a connection (tests). */
  subscriptions(connectionId: string): ReadonlyMap<string, Subscription> {
    return this.connections.get(connectionId)?.subscriptions ?? new Map();
  }

  /**
   * The object woke: the delivery's cursor starts at the clock. Earlier commits
   * reached the sockets of the previous instance; holders reset what that
   * instance served when they see this one (`ReplicaDelivery.instance`).
   */
  start(clock: { epoch: string; revision: number } | undefined): void {
    if (clock && this.delivered === undefined) this.delivered = { epoch: clock.epoch, revision: clock.revision };
  }

  /** A commit was published (K03 `ChangeWake`): deliver everything up to `revision`. */
  wake(revision: number): void {
    for (const host of new Set([...this.recovering.keys(), ...this.fencing.keys()])) this.retryBarriers(host);
    this.wanted = Math.max(this.wanted, revision);
    this.kick();
    this.options.activity?.();
  }

  /** Resolves when no work is queued or running (tests and drains). */
  async settled(): Promise<void> {
    while (this.running) await this.running;
  }

  // ---- connections -----------------------------------------------------------------------

  private connection(socket: SocketView, session: TenantSession): Connection | undefined {
    const epoch = (socket as SocketView & { subscriptionEpoch?: number }).subscriptionEpoch ?? 0;
    if (!Number.isSafeInteger(epoch) || epoch < 0) throw new Error("invalid tenant subscription epoch");
    if (epoch < (this.epochs.get(socket.connectionId) ?? 0)) return undefined;
    // X17m: a first registration, or a new admission on this connection, is checked against the Member's current row.
    const registered = this.connections.get(socket.connectionId);
    if (!registered || epoch > registered.epoch || registered.session.member.id !== session.member.id
      || registered.session.admissionRevision !== session.admissionRevision) {
      if (this.attachRefused(socket.host, session)) {
        if (registered) { this.drop(registered); this.accepted.delete(registered.id); this.connections.delete(registered.id); }
        throw new MemberAccessChangedError();
      }
    }
    this.authority.set(socket.connectionId, 1024 + (socket.connectionId.length + socket.host.length + (socket.replica?.scope.length??0) + (socket.replica?.visibilityScope.length??0) + JSON.stringify(session).length) * 8);
    this.epochs.set(socket.connectionId, epoch);
    let connection = this.connections.get(socket.connectionId);
    if (connection && epoch > connection.epoch) {
      this.drop(connection);
      this.accepted.delete(connection.id);
      connection = undefined;
    }
    const replica = (socket as SocketView & { replica?: { scope: string; visibilityScope: string } | null }).replica ?? null;
    if (!connection) {
      this.accepted.delete(socket.connectionId);
      connection = {
        id: socket.connectionId, host: socket.host, session, negotiated: socket.negotiated, epoch,
        scope: replica?.scope ?? "", visibilityScope: replica?.visibilityScope ?? "",
        subscriptions: new Map(), pending: [], inFlightHead: undefined, pausedScan: undefined, bootstraps: new Map(), initials: new Map(), openingCohort: false, sentRevision: 0, tokens: new Map(),
      };
      this.connections.set(socket.connectionId, connection);
    } else {
      connection.host = socket.host;
      connection.session = session;
      connection.negotiated = socket.negotiated;
      if (replica) { connection.scope = replica.scope; connection.visibilityScope = replica.visibilityScope; }
    }
    return connection;
  }

  /**
   * X17m attach-time member check (#540 re-review B): the session's admitted Member is compared with the tenant's
   * current `members` row (`memberAccessChanged`, as the reducer's own-member re-check). A change committed before the
   * attach (a demotion or removal not yet projected to Control, a reused or leased admission) refuses the connection:
   * the own-membership hand-off on the commit channel (`membershipChanged`) discards the Member's sessions on that
   * holder whose admission predates it, which sends `auth.error membership-changed`, the later-change frame, and the
 * frame that attached is refused (`MemberAccessChangedError`; the tenant answers it with that frame's error). Rust
   * admits live right before the attach, so this only narrows the window in which a stale admission can enter.
   */
  private attachRefused(host: string, session: TenantSession): boolean {
    if (!this.options.currentMember || !memberChecked(session)) return false;
    // #543 re-review: a project developer who is not a Member has the synthesized `developer:<account>` principal and
    // no members row (admitDeveloper; visibility/principal.ts accepts it by the same predicate). Rust never checks at
    // attach, so it is not checked here; a developer who is a Member carries the real row and is.
    if (session.developerSession != null && session.member.id === `developer:${session.identity.account.id}`) return false;
    let current: { row: MemberRow | undefined; revision: number };
    try { current = this.options.currentMember(session.member.id); }
    catch (error) { console.warn("delivery: could not read the session Member at attach", error); return false; }
    if (!memberAccessChanged(session, current.row)) return false;
    span("delivery.attach.refused", { admissionRevision: session.admissionRevision, revision: current.revision });
    // #543 review: the hand-off is scoped to what provably predates the change. The refused session's row differs, so
    // the change committed after its admission R: every session of this Member admitted at <= R predates it, and one
    // admitted later (a fresh sign-in after the change) may match the row and must stay. Filter at R + 1, not at the
    // clock; drop engine connections on this holder only (the payload reaches only this holder; a stale session on
    // another holder is refused at its own attach or was dropped by the commit loop). The watermark stays the clock.
    const filter = session.admissionRevision + 1;
    for (const connection of [...this.connections.values()]) {
      if (connection.host !== host || connection.session.member.id !== session.member.id || connection.session.admissionRevision >= filter) continue;
      this.drop(connection);
      this.connections.delete(connection.id);
    }
    void this.sendOne(host, this.payload([], {}, undefined, {
      revision: filter, members: [session.member.id], accounts: [], watermark: Math.max(current.revision, filter),
    }), 0, true); // #543 re-review: membership-only, so a paused holder still gets it (as the commit loop's hand-off)
    return true;
  }

  private drop(connection: Connection, clearLive = true): void {
    for (const subscription of connection.subscriptions.values()) subscription.mask.clear();
    connection.subscriptions.clear();
    if (clearLive) this.options.live?.clear(connection.id);
    this.waitingOpens -= connection.pending.length;
    connection.pending.length = 0;
    connection.inFlightHead = undefined;
    connection.pausedScan = undefined;
    connection.bootstraps.clear();
    connection.tokens.clear();
    connection.openingCohort = false;
  }

  private cancelPausedIf(connection: Connection, id: string): void {
    if (connection.inFlightHead && connection.inFlightHead.id === id) {
      const bid = connection.inFlightHead.bootstrapId;
      connection.inFlightHead = undefined;
      if (bid !== undefined) {
        const track = connection.bootstraps.get(bid);
        if (track && track.remaining > 0) track.remaining -= 1;
      }
    }
    const paused = connection.pausedScan;
    if (!paused || paused.request.id !== id) return;
    connection.pausedScan = undefined;
    const bid = paused.request.bootstrapId;
    if (bid !== undefined) {
      const track = connection.bootstraps.get(bid);
      if (track && track.remaining > 0) track.remaining -= 1;
    }
  }

  private removePending(connection: Connection, id: string): void {
    const before = connection.pending.length;
    for (let i = connection.pending.length - 1; i >= 0; i--) {
      const item = connection.pending[i]!;
      if (item.id === id) {
        connection.pending.splice(i, 1);
        if (item.bootstrapId !== undefined) {
          const track = connection.bootstraps.get(item.bootstrapId);
          if (track && track.remaining > 0) track.remaining -= 1;
        }
      }
    }
    this.waitingOpens -= before - connection.pending.length;
  }

  private remove(connection: Connection, id: string): void {
    const subscription = connection.subscriptions.get(id);
    if (!subscription) return;
    subscription.mask.clear();
    connection.subscriptions.delete(id);
    connection.tokens.delete(id);
  }

  /** The stream token of a subscription on its socket (one token per subscription; a duplicate collection gets `.n`). */
  private token(connection: Connection, subscription: Subscription): string {
    const existing = connection.tokens.get(subscription.id);
    if (existing) return existing;
    const base = `~${streamIdentity(subscription.path, subscription.argsText)}`;
    const taken = new Set([...connection.tokens].filter(([id]) => connection.subscriptions.has(id)).map(([, token]) => token));
    let token = base;
    for (let n = 2; taken.has(token); n++) token = `${base}.${n}`;
    connection.tokens.set(subscription.id, token);
    return token;
  }

  // ---- the task loop ---------------------------------------------------------------------

  /** A wake that arrived while the loop was finishing; the loop runs once more (BUG-4: a holder's room signal). */
  private again = false;

  private kick(): void {
    if (this.running) { this.again = true; return; }
    this.again = false;
    this.running = this.run().finally(() => {
      this.running = undefined;
      if (this.again) this.kick();
    });
  }

  private async run(): Promise<void> {
    for (;;) {
      const due = this.dueHolder();
      if (due) {
        await this.options.serial(() => this.catchUp(due));
        continue;
      }
      if (this.delivered === undefined || this.wanted > this.delivered.revision) {
        const more = await this.options.serial(() => this.deliverCommits());
        if (more) continue;
      }
      const next = this.nextOpenConnection();
      if (next) {
        let head: OpenRequest | undefined;
        if (!next.pausedScan && next.pending.length > 0) {
          head = next.pending.shift()!;
          this.waitingOpens -= 1;
          next.inFlightHead = head;
        }
        await this.options.serial(() => this.processOpenSlice(next, head));
        continue;
      }
      if (this.delivered !== undefined && this.wanted <= this.delivered.revision) return;
    }
  }

  // ---- BUG-4: per-holder deferral -------------------------------------------------------

  private stallMs(): number { return this.options.stallMs ?? HOLDER_STALL_MS; }
  private get clock(): DeliveryClock { return this.options.clock ?? systemClock; }

  /** Whether `host` can take more now: not backlogged, and its next deferred open work fits. */
  private hasRoom(host: string, deferred?: Deferred): boolean {
    const outlet = this.options.outlet;
    if (outlet.queued(host) >= MAX_QUEUED_PAYLOADS || outlet.backlogged?.(host)) return false;
    const first = deferred?.outbox[0];
    return !first || !outlet.admits || outlet.admits(host, first.payload);
  }

  /**
   * Stops commit delivery to `host` after revision `from` (its channel is full, typically with a large first load's
   * snapshot pages). Every other holder keeps getting commits at once; this one catches up from the log when it has
   * room, or is reset lagged after `HOLDER_STALL_MS` without progress.
   */
  private defer(host: string, from: number): Deferred {
    let deferred = this.behind.get(host);
    if (!deferred) {
      deferred = { from, outbox: [], waiting: false, attempts: 0 };
      this.behind.set(host, deferred);
      this.startTicker();
    }
    this.awaitRoom(host, deferred);
    return deferred;
  }

  /**
   * BUG-4b: stall ticks, one every `HOLDER_STALL_MS / STALL_TICKS` while any holder is deferred. Each tick watches
   * every holder of this tenant, deferred or not (r4609198131: the holder blocking a claim may have nothing more to
   * send): one with work on its channel and no RPC completed for `STALL_TICKS` ticks in a row is stalled, as Rust's
   * send-stall timeout. Counted in ticks, so time this isolate spends on its own work cannot fake a stall. A stalled
   * holder is reset `change-feed-lagged` and its stuck RPC stops holding the isolate's credits. Each deferred
   * holder's isolate claim ticks too, so a claim never waits on a stalled RPC of another tenant either.
   */
  private startTicker(): void {
    if (this.ticker !== undefined) return;
    this.ticker = this.clock.setTimeout(() => {
      this.ticker = undefined;
      if (!this.behind.size) { this.watch.clear(); return; }
      const outlet = this.options.outlet;
      let wake = false;
      const hosts = new Set([...this.behind.keys(), ...[...this.connections.values()].map((c) => c.host)]);
      for (const host of this.watch.keys()) if (!hosts.has(host)) this.watch.delete(host);
      for (const host of hosts) {
        if (this.paused(host)) { this.watch.delete(host); continue; }
        const progress = outlet.progress?.(host) ?? 0;
        const state = this.watch.get(host);
        if (outlet.queued(host) > 0 && state && progress === state.seen) state.ticks += 1;
        else this.watch.set(host, { ticks: 0, seen: progress });
        if ((this.watch.get(host)?.ticks ?? 0) >= STALL_TICKS) {
          this.watch.delete(host);
          this.undefer(host);
          outlet.abandon?.(host);
          this.requestRecovery(host);
          wake = true;
        }
      }
      for (const host of this.behind.keys()) if (outlet.claimTick?.(host, STALL_TICKS)) wake = true;
      if (wake) this.kick();
      this.startTicker();
    }, Math.max(1, this.stallMs() / STALL_TICKS));
  }

  /** Its next waiting payload fits, or (none waiting) it has room for the next catch-up chunk. */
  private ready(host: string, deferred: Deferred): boolean {
    return this.hasRoom(host, deferred);
  }

  private undefer(host: string): void {
    const deferred = this.behind.get(host);
    if (!deferred) return;
    this.behind.delete(host);
    this.options.outlet.unclaim?.(host);
  }

  /** One wake when the holder drains (or, its queue being empty, when isolate credits are released). */
  private awaitRoom(host: string, deferred: Deferred): void {
    if (deferred.waiting) return;
    deferred.waiting = true;
    const outlet = this.options.outlet;
    const signal = outlet.queued(host) > 0 ? (deferred.attempts = 0, outlet.idle(host))
      : new Promise<void>((resolve) => this.clock.setTimeout(resolve, backoff(deferred.attempts++)));
    void signal.then(() => {
      deferred.waiting = false;
      if (this.behind.get(host) === deferred) this.kick();
    });
  }

  /** A deferred holder that now has room, or that stalled past the bound. */
  private dueHolder(): string | undefined {
    for (const [host, deferred] of this.behind) {
      if (this.paused(host)) { this.undefer(host); continue; }
      if (this.ready(host, deferred)) return host;
      this.awaitRoom(host, deferred);
    }
    return undefined;
  }

  /**
   * One step of a deferred holder's catch-up, in order: payloads waiting in its outbox go out while each is admitted;
   * with none left, the next `CATCHUP_REVISIONS` commits after `from` are read again from the change log for its
   * connections only (each with its watermark) into the outbox. Its live queries are re-snapshotted at the head of
   * each chunk: the main feed does not evaluate them while it is deferred, so every result changed since the last one
   * it was sent precedes any watermark that certifies it. The holder leaves the deferred state once nothing remains.
   */
  private async catchUp(host: string): Promise<void> {
    const deferred = this.behind.get(host);
    if (!deferred || this.paused(host)) return;
    // A stalled holder is reset by the stall ticks (`startTicker`); one without room waits.
    if (!this.ready(host, deferred)) return this.awaitRoom(host, deferred);
    if (deferred.outbox.length) {
      while (deferred.outbox.length && this.hasRoom(host, deferred)) {
        const { payload, revision } = deferred.outbox.shift()!;
        void this.sendOne(host, payload, revision);
      }
      if (deferred.outbox.length) this.awaitRoom(host, deferred);
      return;
    }
    const through = this.delivered?.revision ?? deferred.from;
    if (deferred.from >= through) { this.undefer(host); await this.replayQueries(host); return; }
    const ids = new Set([...this.connections.values()].filter((c) => c.host === host).map((c) => c.id));
    const chunk = await this.options.read((db) => {
      const clock = readClock(sqlOf(db));
      if (clock.retained > deferred.from) return undefined; // the log no longer covers it
      const to = Math.min(through, deferred.from + CATCHUP_REVISIONS);
      const live = ids.size ? this.options.live?.applyFeedSnapshot(db, { kind: "reset" }, undefined, ids) : undefined;
      const payloads: Array<[string, ReplicaDelivery, number]> = [];
      if (live?.size) {
        const sockets: Record<string, SocketWork> = {};
        for (const [id, frames] of live) {
          const connection = this.connections.get(id);
          if (connection) sockets[id] = { ops: frames.map((text): SocketOp => ["f", text]), subscriptionEpoch: connection.epoch } as ScopedSocketWork;
        }
        payloads.push([host, this.payload([], sockets), 0]);
      }
      for (const transaction of readTransactions(sqlOf(db), clock.epoch, deferred.from, to)) payloads.push(...this.deliverTransaction(db, transaction, host));
      return { payloads, to };
    });
    if (this.behind.get(host) !== deferred) return;
    if (!chunk) { this.undefer(host); this.requestRecovery(host); return; }
    deferred.from = chunk.to;
    for (const [, payload, revision] of chunk.payloads) this.queueDeferred(deferred, payload, revision);
  }

  /** Appends `payload` to a deferred holder's outbox in parts under the RPC cap; the revision rides the last part. */
  private queueDeferred(deferred: Deferred, payload: ReplicaDelivery, revision: number): void {
    const parts = splitPayload(payload);
    parts.forEach((part, index) => deferred.outbox.push({ payload: part, revision: index === parts.length - 1 ? revision : 0 }));
  }

  private socketPayload(connection: Connection, work: SocketWork, binary?: readonly Uint8Array[]): ReplicaDelivery {
    return this.payload([], { [connection.id]: { ...work, subscriptionEpoch: connection.epoch } as ScopedSocketWork }, undefined, undefined, binary);
  }

  /**
   * Snapshot pages in the middle of an open wait for room on their holder's channel instead of being refused there
   * (a refusal resets the whole holder); the scan already waits for the channel between chunks (`drain`).
   */
  private async postWhenRoom(connection: Connection, work: SocketWork): Promise<void> {
    const outlet = this.options.outlet;
    if (outlet.admits) {
      const payload = this.socketPayload(connection, work);
      const clock = this.clock, deadline = clock.now() + this.stallMs();
      for (let left = deadline - clock.now(), attempt = 0; left > 0 && !this.paused(connection.host) && !outlet.admits(connection.host, payload); left = deadline - clock.now()) {
        let timer: unknown;
        const queued = outlet.queued(connection.host) > 0;
        const bound = new Promise<void>((resolve) => { timer = clock.setTimeout(resolve, queued ? left : Math.min(backoff(attempt++), left)); });
        await (queued ? Promise.race([outlet.idle(connection.host), bound]) : bound);
        clock.clearTimeout(timer);
      }
    }
    this.post(connection, work);
  }

  /** Round robin over connections with pending opens, paused scans, or ready bootstrap completions. */
  private nextOpenConnection(): Connection | undefined {
    const ids: string[] = [];
    const iter = this.connections.keys();
    for (;;) {
      const next = iter.next();
      if (next.done) break;
      const id = next.value;
      const c = this.connections.get(id)!;
      if (this.paused(c.host) || this.behind.has(c.host)) continue;
      if (c.pending.length > 0 || c.pausedScan !== undefined || this.hasReadyBootstrap(c)) ids.push(id);
    }
    if (!ids.length) return undefined;
    ids.sort(byId);
    let chosen = ids[0]!;
    if (this.lastOpened !== undefined) {
      for (let i = 0; i < ids.length; i++) {
        if (ids[i]! > this.lastOpened) { chosen = ids[i]!; break; }
      }
    }
    this.lastOpened = chosen;
    return this.connections.get(chosen);
  }

  private hasReadyBootstrap(connection: Connection): boolean {
    if (connection.bootstraps.size === 0) return false;
    const iter = connection.bootstraps.values();
    for (;;) {
      const next = iter.next();
      if (next.done) break;
      const track = next.value;
      if (track.remaining === 0 && !track.hasMore) return true;
    }
    return false;
  }

  private cohortRemaining(connection: Connection): boolean {
    return connection.pending.length > 0 || connection.inFlightHead !== undefined || connection.pausedScan !== undefined;
  }

  /**
   * DOD #3: processes one cooperative cohort slice of `connection`'s pending opens inside ONE
   * `this.options.read(...)` turn (1 `readClock`, 1 `members` visibility lookup, batched `acl.ensure`,
   * inline `snapshotCache`), yielding cleanly between slices so interactive reducers never starve.
   */
  private async processOpenSlice(connection: Connection, dequeuedHead?: OpenRequest): Promise<void> {
    const head = dequeuedHead && connection.inFlightHead === dequeuedHead ? dequeuedHead : undefined;
    if (connection.inFlightHead === dequeuedHead) connection.inFlightHead = undefined;
    if (this.connections.get(connection.id) !== connection) return;
    if (head) {
      connection.pending.unshift(head);
      this.waitingOpens += 1;
    }
    // Drop a paused scan whose initial request was superseded or closed.
    if (connection.pausedScan) {
      const ref = connection.pausedScan.request.initial;
      if (ref && !connection.initials.has(ref.generation)) {
        const bid = connection.pausedScan.request.bootstrapId;
        connection.pausedScan = undefined;
        if (bid !== undefined) {
          const track = connection.bootstraps.get(bid);
          if (track && track.remaining > 0) track.remaining -= 1;
        }
      }
    }
    if (this.delivered === undefined || this.wanted > this.delivered.revision) {
      await this.deliverCommits();
    }
    if (this.connections.get(connection.id) !== connection || this.behind.has(connection.host) || this.paused(connection.host)) return;

    const runSlice = () => {
      const pendingBefore = connection.pending.length;
      return this.options.read((db) => {
        const res = runCohortSlice(db, {
          session: connection.session,
          module: this.options.module(),
          sumNegotiated: connection.negotiated.setDigest,
          paged: connection.negotiated.snapshotPages && !connection.negotiated.nativeRows,
          packedBootstrap: connection.negotiated.packedPages === true && connection.negotiated.bulkBootstrap === true,
          scope: connection.scope,
          visibilityScope: connection.visibilityScope,
          registry: this.registry,
          delivered: this.delivered,
          pending: connection.pending,
          paused: connection.pausedScan,
          nextTableId: (bootstrapId) => {
            const track = connection.bootstraps.get(bootstrapId);
            if (!track) return 0;
            const id = track.nextTableId;
            track.nextTableId = (track.nextTableId + 1) & 0xffff;
            return id;
          },
          sliceRows: this.options.bootstrapSliceRows ?? BOOTSTRAP_SLICE_ROWS,
          sliceBytes: this.options.bootstrapSliceBytes ?? BOOTSTRAP_SLICE_BYTES,
          sliceMaxOpens: BOOTSTRAP_SLICE_MAX_OPENS,
        });
        return { res, delta: connection.pending.length - pendingBefore };
      });
    };

    let turn = await runSlice();
    this.waitingOpens += turn.delta;
    if (turn.res.kind === "needsCommitDelivery") {
      await this.deliverCommits();
      if (this.connections.get(connection.id) !== connection || this.behind.has(connection.host) || this.paused(connection.host)) return;
      turn = await runSlice();
      this.waitingOpens += turn.delta;
      if (turn.res.kind === "needsCommitDelivery") return;
    }

    if (turn.res.kind === "fallbackAtomic") {
      connection.pausedScan = undefined;
      await this.processOpen(connection, turn.res.request);
      if (this.connections.get(connection.id) === connection && this.delivered) {
        this.flushCompletedBootstraps(connection, { epoch: this.delivered.epoch, revision: this.delivered.revision });
      }
      return;
    }

    const slice = turn.res;
    this.stats.bootstrapSlices += 1;
    this.stats.bootstrapClockReads += slice.stats.clockReads;
    this.stats.bootstrapMemberReads += slice.stats.memberReads;
    connection.pausedScan = slice.paused;

    const completed = slice.completed;
    for (let i = 0; i < completed.length; i++) {
      const item = completed[i]!;
      const isLast = i === completed.length - 1 && !slice.twoPass && !this.cohortRemaining(connection);
      this.finishCompletedOpen(connection, item, isLast);
      if (this.connections.get(connection.id) !== connection) return;
    }

    if (slice.twoPass) {
      await this.finishTwoPassOpen(connection, slice.twoPass);
      if (this.connections.get(connection.id) !== connection) return;
    }

    this.flushCompletedBootstraps(connection, { epoch: slice.clock.epoch, revision: slice.clock.revision });
  }

  private finishCompletedOpen(connection: Connection, item: CompletedOpen, isLastOfCohort: boolean): void {
    const request = item.request;
    this.stats.opens += 1;
    this.stats.statements += item.progress.statements;
    this.stats.rowsRead += item.progress.rowsRead;
    const seen = this.openRows.get(request.path);
    this.openRows.set(request.path, seen === undefined ? item.progress.rowsRead : 0.7 * seen + 0.3 * item.progress.rowsRead);
    this.recordBootstrapOutcome(connection, request, item.subscription !== undefined, item.binaryBytes, item.packedTable);

    const current = this.connections.get(connection.id) === connection && (!request.initial || connection.initials.has(request.initial.generation));
    if (!current) return;

    const opened: Record<string, string> = {};
    if (item.subscription) {
      connection.subscriptions.set(item.subscription.id, item.subscription);
      this.options.activity?.();
      connection.tokens.delete(item.subscription.id);
      opened[item.subscription.id] = item.subscription.path;
    }

    const ops = item.ops;
    const binary = item.binary.length > 0 ? item.binary : undefined;
    if (isLastOfCohort && connection.openingCohort && this.hasMixedEpochs(connection)) {
      ops.push(["x"]);
      this.post(connection, { ops: ops.splice(0), ...(request.initial ? { initialScope: request.initial } : {}) }, binary);
      this.drop(connection);
      this.connections.delete(connection.id);
      return;
    }

    const bootstrap = isLastOfCohort ? this.takeBootstrapWatermark(connection) : undefined;
    const initialCompletions = this.collectInitialCompletions(request.initial, ops);
    let allAccepted = initialCompletions.length > 0;
    for (let i = 0; i < initialCompletions.length; i++) {
      if (initialCompletions[i]!.outcome !== "accepted") { allAccepted = false; break; }
    }
    const certified = !request.initial || allAccepted;
    if (bootstrap && certified) ops.push(bootstrap);
    const after: SocketWork | undefined = bootstrap && !certified ? { ops: [bootstrap] } : undefined;
    const last: SocketWork = {
      ops: ops.splice(0),
      initialCompletions,
      ...(request.initial ? { initialScope: request.initial } : {}),
      ...(item.subscription ? { opened } : { removed: [request.id] }),
    };
    this.postOrDefer(connection, last, after, binary);
  }

  private async finishTwoPassOpen(connection: Connection, twoPass: TwoPassCold): Promise<void> {
    const request = twoPass.request;
    const ops: SocketOp[] = [];
    const current = () => this.connections.get(connection.id) === connection && (!request.initial || connection.initials.has(request.initial.generation));
    const flush = async () => {
      if (!ops.length || !current()) return;
      await this.postWhenRoom(connection, { ops: ops.splice(0), ...(request.initial ? { initialScope: request.initial } : {}) });
    };
    let subscription: Subscription | undefined;
    try {
      subscription = await finishTwoPassCold(twoPass, {
        read: this.options.read,
        scope: connection.scope,
        visibilityScope: connection.visibilityScope,
        emit: (frames) => { for (let i = 0; i < frames.length; i++) ops.push(["f", frames[i]!]); },
        drain: async () => { await flush(); await this.options.outlet.idle(connection.host); },
      });
    } catch (error) {
      ops.push(["f", errorFrame(request.id, request.path, error instanceof Error ? error.message : String(error))]);
    }
    this.finishCompletedOpen(
      connection,
      { request, subscription, ops, binary: [], progress: twoPass.progress, binaryBytes: 0, packedTable: false },
      !this.cohortRemaining(connection),
    );
  }

  private hasMixedEpochs(connection: Connection): boolean {
    let first: string | undefined;
    const subIter = connection.subscriptions.values();
    for (;;) {
      const next = subIter.next();
      if (next.done) break;
      const epoch = next.value.cursor.epoch;
      if (first === undefined) first = epoch;
      else if (epoch !== first) return true;
    }
    const liveEpochs = this.options.live?.epochs(connection.id);
    if (liveEpochs) {
      for (let i = 0; i < liveEpochs.length; i++) {
        const epoch = liveEpochs[i]!;
        if (first === undefined) first = epoch;
        else if (epoch !== first) return true;
      }
    }
    return false;
  }

  private takeBootstrapWatermark(connection: Connection): SocketOp | undefined {
    if (!connection.openingCohort || this.cohortRemaining(connection)) return undefined;
    let minRev = Number.POSITIVE_INFINITY;
    let count = 0;
    const iter = connection.subscriptions.values();
    for (;;) {
      const next = iter.next();
      if (next.done) break;
      count += 1;
      const rev = next.value.cursor.revision;
      if (rev < minRev) minRev = rev;
    }
    if (count > 0 && minRev >= connection.sentRevision) {
      connection.sentRevision = minRev;
      connection.openingCohort = false;
      return ["f", watermarkFrame(minRev)];
    }
    return undefined;
  }

  private collectInitialCompletions(ref: InitialRequestRef | undefined, ops: readonly SocketOp[]): InitialCompletion[] {
    if (!ref) return [];
    const out: InitialCompletion[] = [];
    for (let i = 0; i < ops.length; i++) {
      const c = initialCompletion(ref, ops[i]!, i);
      if (c) out.push(c);
    }
    return out;
  }

  private postOrDefer(connection: Connection, last: SocketWork, after?: SocketWork, binary?: readonly Uint8Array[]): void {
    const outlet = this.options.outlet;
    const payload = this.socketPayload(connection, last, binary);
    if (outlet.admits && !this.paused(connection.host) && (this.behind.has(connection.host) || !outlet.admits(connection.host, payload))) {
      const deferred = this.defer(connection.host, this.delivered?.revision ?? 0);
      this.queueDeferred(deferred, payload, 0);
      if (after) this.queueDeferred(deferred, this.socketPayload(connection, after), 0);
      return;
    }
    this.post(connection, last, binary);
    if (after) this.post(connection, after);
  }

  private recordBootstrapOutcome(connection: Connection, request: OpenRequest, opened: boolean, binaryBytes: number, packedTable: boolean): void {
    if (request.bootstrapId === undefined) return;
    const track = connection.bootstraps.get(request.bootstrapId);
    if (!track) return;
    if (track.remaining > 0) track.remaining -= 1;
    if (opened) track.opened += 1;
    else track.errors += 1;
    track.binaryBytes += binaryBytes;
    if (packedTable) track.tables += 1;
  }

  private flushCompletedBootstraps(connection: Connection, cursor: { readonly epoch: string; readonly revision: number }): void {
    if (connection.bootstraps.size === 0) return;
    const doneIds: string[] = [];
    const ops: SocketOp[] = [];
    const iter = connection.bootstraps.values();
    for (;;) {
      const next = iter.next();
      if (next.done) break;
      const track = next.value;
      if (track.remaining > 0 || track.hasMore) continue;
      doneIds.push(track.id);
      ops.push([
        "f",
        bootstrapCompleteFrame({
          id: track.id,
          cursor,
          opened: track.opened,
          errors: track.errors,
          packed: track.packed,
          tables: track.tables,
          binaryBytes: track.binaryBytes,
        }),
      ]);
    }
    for (let i = 0; i < doneIds.length; i++) connection.bootstraps.delete(doneIds[i]!);
    if (ops.length > 0) this.postOrDefer(connection, { ops });
  }

  private async processOpen(connection: Connection, request: OpenRequest): Promise<void> {
    if (this.connections.get(connection.id) !== connection) return;
    if (!spanTimingOn()) return this.processOpenTimed(connection, request, () => {});
    const openStarted = Date.now();
    const before = { statements: this.stats.statements, rowsRead: this.stats.rowsRead, sql: sqlTotals.statements, sqlRows: sqlTotals.rowsRead };
    let drainMs = 0, drains = 0;
    try { await this.processOpenTimed(connection, request, (ms) => { drainMs += ms; drains++; }); }
    finally { span("tenant.open", { path: request.path, runMs: Date.now() - openStarted, drainMs, drains, pending: connection.pending.length, queuedAfter: this.options.outlet.queued(connection.host),
      statements: this.stats.statements - before.statements, rowsRead: this.stats.rowsRead - before.rowsRead,
      sql: sqlTotals.statements - before.sql, sqlRows: sqlTotals.rowsRead - before.sqlRows }); }
  }

  private async processOpenTimed(connection: Connection, request: OpenRequest, drained: (ms: number) => void): Promise<void> {
    // Every commit up to now is delivered before the snapshot is read, so the subscription joins at the clock.
    await this.deliverCommits();
    if (this.behind.has(connection.host) && this.connections.get(connection.id) === connection) {
      // Its holder's commits are deferred: the open waits for the catch-up so its subscription joins at the clock.
      connection.pending.unshift(request);
      this.waitingOpens += 1;
      return;
    }
    const ops: SocketOp[] = [];
    const current = () => this.connections.get(connection.id) === connection && (!request.initial || connection.initials.has(request.initial.generation));
    const flush = async () => {
      if (!ops.length || !current()) return;
      await this.postWhenRoom(connection, { ops: ops.splice(0), ...(request.initial?{initialScope:request.initial}:{}) });
    };
    const progress: ScanProgress = { statements: 0, rowsRead: 0 };
    const subscription = await openReplica(request, {
      session: connection.session,
      module: this.options.module(),
      sumNegotiated: connection.negotiated.setDigest,
      paged: connection.negotiated.snapshotPages && !connection.negotiated.nativeRows,
      scope: connection.scope,
      visibilityScope: connection.visibilityScope,
      registry: this.registry,
      read: this.options.read,
      emit: (frames) => { for (const text of frames) ops.push(["f", text]); },
      drain: async () => { const t = Date.now(); await flush(); await this.options.outlet.idle(connection.host); drained(Date.now() - t); },
      progress,
    });
    this.stats.opens += 1;
    this.stats.statements += progress.statements;
    this.stats.rowsRead += progress.rowsRead;
    const seen = this.openRows.get(request.path);
    this.openRows.set(request.path, seen === undefined ? progress.rowsRead : 0.7 * seen + 0.3 * progress.rowsRead);
    this.recordBootstrapOutcome(connection, request, subscription !== undefined, 0, false);
    if (!current()) return;
    const opened: Record<string, string> = {};
    if (subscription) {
      // The connection may have closed or reopened the id while this open ran.
      connection.subscriptions.set(subscription.id, subscription);
      this.options.activity?.();
      connection.tokens.delete(subscription.id);
      opened[subscription.id] = subscription.path;
    }
    // Mixed database epochs cannot share a numeric certificate: Rust ends the connection, and the client's
    // reconnect re-admits every subscription in the current epoch (lib.rs 1859-1866).
    if (!connection.pending.length && connection.openingCohort && new Set([...connection.subscriptions.values()].map((s) => s.cursor.epoch).concat(this.options.live?.epochs(connection.id) ?? [])).size > 1) {
      ops.push(["x"]);
      this.post(connection, { ops: ops.splice(0), ...(request.initial?{initialScope:request.initial}:{}) });
      this.drop(connection);
      this.connections.delete(connection.id);
      return;
    }
    // Bootstrap watermark (`bootstrap_watermark_after_sent_snapshots`): once the cohort's snapshots are all out.
    let bootstrap: SocketOp | undefined;
    if (!connection.pending.length && connection.openingCohort) {
      const revisions = [...connection.subscriptions.values()].map((s) => s.cursor.revision);
      if (revisions.length) {
        const revision = Math.min(...revisions);
        if (revision >= connection.sentRevision) {
          bootstrap = ["f", watermarkFrame(revision)];
          connection.sentRevision = revision;
          connection.openingCohort = false;
        }
      }
    }
    const initialCompletions = request.initial ? ops.flatMap((op, index) => { const c = initialCompletion(request.initial!, op, index); return c ? [c] : []; }) : [];
    // X17s: initial-only work may carry a watermark only after its request was accepted (protocol.ts
    // `initialDeliveryOnly`). When the cohort's last open was refused (`replica.needHashes`, an error), the outlet
    // refused the whole payload and the engine reset every replica of the socket `change-feed-lagged`. The watermark
    // certifies the cohort's other subscriptions, not this request: it then follows as ordinary work, in order.
    const certified = !request.initial || (initialCompletions.length > 0 && initialCompletions.every((c) => c.outcome === "accepted"));
    if (bootstrap && certified) ops.push(bootstrap);
    const after: SocketWork | undefined = bootstrap && !certified ? { ops: [bootstrap] } : undefined;
    const last: SocketWork = { ops: ops.splice(0), initialCompletions, ...(request.initial?{initialScope:request.initial}:{}), ...(subscription ? { opened } : { removed: [request.id] }) };
    const outlet = this.options.outlet;
    if (outlet.admits && !this.paused(connection.host) && (this.behind.has(connection.host) || !outlet.admits(connection.host, this.socketPayload(connection, last)))) {
      // BUG-4: no room on this holder's channel. Its commits wait with this work (it was read at `delivered`); the
      // invocation queue is released, so every other holder keeps getting commits.
      const deferred = this.defer(connection.host, this.delivered?.revision ?? 0);
      this.queueDeferred(deferred, this.socketPayload(connection, last), 0);
      if (after) this.queueDeferred(deferred, this.socketPayload(connection, after), 0);
      return;
    }
    this.post(connection, last);
    if (after) this.post(connection, after);
  }

  /** Reads and delivers every committed transaction after the delivery's cursor. True when more arrived meanwhile. */
  private async deliverCommits(): Promise<boolean> {
    const target = this.wanted;
    try { this.knownHosts = await this.options.outlet.hosts(); } catch (error) { console.error("delivery: holder list failed", error); }
    const work = await this.options.read((db) => {
      const before = { statements: db.stats.statements, rowsRead: db.stats.rowsRead };
      try {
        return this.commitWork(db);
      } finally {
        this.stats.commitStatements += db.stats.statements - before.statements;
        this.stats.commitRowsRead += db.stats.rowsRead - before.rowsRead;
      }
    });
    await this.sendAll(work.payloads);
    this.wanted = Math.max(this.wanted, work.clock.revision);
    return this.wanted > target;
  }

  /** The synchronous part of `deliverCommits`, inside one Query invocation. */
  private commitWork(db: StorageSession): { payloads: Array<[string, ReplicaDelivery, number]>; clock: { revision: number } } {
    {
      const clock = readClock(sqlOf(db));
      if (this.delivered === undefined) {
        // First wake of this instance: nothing before the clock is owed to anyone it knows.
        this.delivered = { epoch: clock.epoch, revision: clock.revision };
        return { payloads: [] as Array<[string, ReplicaDelivery, number]>, clock };
      }
      if (clock.revision < this.delivered.revision || clock.retained > this.delivered.revision) {
        // FeedEvent::Reset: the log no longer holds what follows the delivery's cursor (pruned, or the
        // database was replaced by one at an earlier revision); nothing can say what each client holds.
        const payloads = this.resetAll("change-feed-reset", this.options.live?.applyFeedSnapshot(db, { kind: "reset" }));
        this.delivered = { epoch: clock.epoch, revision: clock.revision };
        return { payloads, clock };
      }
      // A new epoch with the log intact (an import that kept the revisions) is delivered as Rust's feed delivers it:
      // transactions carry the new epoch, subscriptions keep their cursor's (lib.rs, feed task).
      const payloads: Array<[string, ReplicaDelivery, number]> = [];
      for (const host of new Set([...this.connections.values()].map((c) => c.host))) {
        if (this.behind.has(host) || this.paused(host)) continue;
        if (this.options.outlet.queued(host) >= MAX_QUEUED_PAYLOADS || this.options.outlet.backlogged?.(host)) this.defer(host, this.delivered.revision);
      }
      const transactions = readTransactions(sqlOf(db), clock.epoch, this.delivered.revision, clock.revision);
      let previous = this.delivered.revision;
      for (const transaction of transactions) {
        this.registry.apply(transaction, previous);
        previous = transaction.revision;
        payloads.push(...this.deliverTransaction(db, transaction));
      }
      this.delivered = { epoch: clock.epoch, revision: clock.revision };
      return { payloads, clock };
    }
  }

  /** Every subscription of every connection gets `replica.reset` (lib.rs 2367-2386, replica.rs 1340-1355). */
  private resetAll(reason: string, live?: ReadonlyMap<string, string[]>): Array<[string, ReplicaDelivery, number]> {
    const byHost = new Map<string, Record<string, SocketWork>>();
    for (const host of [...this.behind.keys()]) this.undefer(host); // every subscription resets; deferred work is moot
    for (const connection of this.connections.values()) {
      const ops: SocketOp[] = [...(live?.get(connection.id) ?? []).map((text): SocketOp => ["f", text]), ...[...connection.subscriptions.values()].sort((a, b) => byId(a.id, b.id)).map((s) => ["f", resetFrame(s.id, s.path, reason)] as const)];
      const removed = [...connection.subscriptions.keys()];
      this.stats.resets += removed.length;
      this.drop(connection, false);
      connection.sentRevision = 0;
      if (!ops.length) continue;
      let sockets = byHost.get(connection.host);
      if (!sockets) byHost.set(connection.host, (sockets = {}));
      sockets[connection.id] = { ops, removed, subscriptionEpoch: connection.epoch } as ScopedSocketWork;
    }
    return [...byHost].map(([host, sockets]) => [host, this.payload([], sockets), 0]);
  }

  /** One committed transaction for every connection: frames per socket, shared texts once. */
  private deliverTransaction(db: StorageSession, transaction: FeedTransaction, only?: string): Array<[string, ReplicaDelivery, number]> {
    if (!only) this.stats.commits += 1;
    // Ruling 0048(a): evaluate first, then prepend frames to each socket's replica work. A catch-up (`only`) sends
    // its own re-snapshot of the holder's live queries ahead of the chunk instead.
    const deferred = only ? new Set<string>() : new Set([...this.connections.values()].filter((c) => this.behind.has(c.host)).map((c) => c.id));
    const live = only ? undefined : this.options.live?.applyFeedSnapshot(db, {
      kind: "transaction", epoch: transaction.epoch, revision: transaction.revision,
      changes: transaction.changes.map((change) => ({ ...change,
        oldValue: change.oldValue && typeof change.oldValue === "object" && !Array.isArray(change.oldValue) ? change.oldValue : null,
        newValue: change.newValue && typeof change.newValue === "object" && !Array.isArray(change.newValue) ? change.newValue : null,
      })),
    }, undefined, undefined, deferred.size ? deferred : undefined); // BUG-4: a deferred holder's are re-run in its catch-up
    const collapsed = new CollapsedChanges(transaction.changes);
    const membership = membershipChanges(transaction);
    // One set of reads per transaction, shared by every subscription of every connection (no SQL per subscriber).
    const reads = new TransactionReads({
      sql: db,
      kinds: (table) => db.catalogOf(table).columns,
      clock: () => { const c = readClock(sqlOf(db)); return { revision: c.revision, retained: c.retained }; },
    });
    const eventShare = new EventShare(new EvalMemo());
    const byHost = new Map<string, { sockets: Record<string, SocketWork>; shared: string[]; index: Map<string, number> }>();
    const hostPool = (host: string) => {
      let entry = byHost.get(host);
      if (!entry) {
        entry = { sockets: {}, shared: [], index: new Map() };
        byHost.set(host, entry);
      }
      return entry;
    };
    for (const connection of [...this.connections.values()].sort((a, b) => byId(a.id, b.id))) {
      if (only !== undefined && connection.host !== only) continue;
      const session = connection.session;
      if (membership && transaction.revision > session.admissionRevision
        && (membership.members.includes(session.member.id) || membership.accounts.includes(session.identity.account.id))) {
        // The holder discards the session and sends `auth.error membership-changed` then the watermark.
        this.drop(connection);
        this.connections.delete(connection.id);
        continue;
      }
      // BUG-4: a deferred holder gets this commit (and its watermark) from the log in its catch-up.
      if (only === undefined && this.behind.has(connection.host)) continue;
      const queryFrames = live?.get(connection.id) ?? [];
      const { frames, removed } = applyTransaction(connection.subscriptions, transaction, collapsed, reads, eventShare, this.options.tenantId);
      for (const subscription of removed) {
        subscription.mask.clear();
        connection.tokens.delete(subscription.id);
      }
      connection.sentRevision = Math.max(connection.sentRevision, transaction.revision);
      const pool = hostPool(connection.host);
      const share = (text: string) => {
        let at = pool.index.get(text);
        if (at === undefined) { at = pool.shared.length; pool.shared.push(text); pool.index.set(text, at); }
        return at;
      };
      const ops: SocketOp[] = [...queryFrames.map((text): SocketOp => ["f", text]), ...frames.map((frame) => this.op(connection, frame, share))];
      const watermark = Math.min(transaction.revision, ...(this.options.live?.computedRevisions(connection.id) ?? []));
      pool.sockets[connection.id] = { ops, watermark, subscriptionEpoch: connection.epoch, ...(removed.length ? { removed: removed.map((s) => s.id) } : {}) } as ScopedSocketWork;
    }

    // A commit's watermark reaches every holder, including those with no work this time; each gets only its texts.
    const out: Array<[string, ReplicaDelivery, number]> = [];
    const hosts = only !== undefined ? new Set([only]) : new Set([...byHost.keys(), ...this.knownHosts].filter((host) => !this.behind.has(host)));
    for (const host of hosts) {
      const entry = byHost.get(host);
      out.push([host, this.payload(entry ? entry.shared : [], entry ? entry.sockets : {}, transaction.revision, membership && { revision: transaction.revision, ...membership }), transaction.revision]);
    }
    return out;
  }

  /** Holders registered with the tenant (refreshed before each send round). */
  private knownHosts: string[] = [];

  private op(connection: Connection, frame: FeedFrame, share: (text: string) => number): SocketOp {
    const batch = connection.negotiated.batchFrames;
    switch (frame.kind) {
      case "transaction":
        return batch ? ["i", share(transactionFrame(frame, false))] : ["f", connection.negotiated.noOldValues ? compactTransaction(frame) : transactionFrame(frame, true)];
      case "delta": {
        const s = frame.subscription;
        const delta = { path: s.path, cursor: s.cursor, upserts: frame.upserts, deleted: frame.deleted };
        if (!batch) return ["f", deltaFrame(s.id, { ...delta, digest: s.digest.digest(), truncated: s.window.truncated })];
        const token = this.token(connection, s);
        return ["d", s.id, token, share(deltaBody(token, delta)), deltaTail(s.digest.digest(), s.window.truncated)];
      }
      case "ready": {
        const s = frame.subscription;
        if (!batch) return ["f", readyFrame(s.id, s.cursor, s.digest.digest(), s.definition, s.path, s.window.truncated)];
        const token = this.token(connection, s);
        return ["r", s.id, token, readyFrame(token, s.cursor, s.digest.digest(), s.definition, s.path, s.window.truncated)];
      }
      case "needHashes":
        return ["f", needHashesFrame(frame.id, frame.path)];
    }
  }

  private payload(shared: readonly string[], sockets: Record<string, SocketWork>, watermark?: number, membership?: ReplicaDelivery["membership"], binary?: readonly Uint8Array[]): ReplicaDelivery {
    return {
      v: REPLICA_DELIVERY_VERSION, instance: this.instance, scopeFence: 1, shared, ...(binary && binary.length ? { binary } : {}), sockets,
      ...(watermark !== undefined ? { watermark } : {}), ...(membership ? { membership } : {}),
    };
  }

  /** Work for one socket outside a commit (opens, refusals). */
  private post(connection: Connection, work: SocketWork, binary?: readonly Uint8Array[]): void {
    void this.send(connection.host, this.payload([], { [connection.id]: { ...work, subscriptionEpoch: connection.epoch } as ScopedSocketWork }, undefined, undefined, binary), 0);
  }

  /**
   * A batch's payloads, in order. BUG-4: a holder that has no room for the next one (many commits coalesced into one
   * batch, or a full channel) is deferred with it: it and the rest of the batch for that holder wait in its outbox,
   * already computed and in order, instead of being refused (a refusal resets the whole holder).
   */
  private async sendAll(payloads: Array<[string, ReplicaDelivery, number]>): Promise<void> {
    const outlet = this.options.outlet;
    for (const [host, payload, revision] of payloads) {
      if (this.paused(host)) { void this.send(host, payload, revision); continue; }
      let deferred = this.behind.get(host);
      if (!deferred && outlet.admits) {
        const parts = splitPayload(payload);
        let fits = true;
        for (const part of parts) if (!outlet.admits(host, part)) { fits = false; break; }
        if (!fits) deferred = this.defer(host, this.delivered?.revision ?? 0);
      }
      if (deferred) this.queueDeferred(deferred, payload, revision);
      else void this.send(host, payload, revision);
    }
  }

  private send(host: string, payload: ReplicaDelivery, revision: number): Promise<void> {
    if (this.paused(host)) {
      // Auth invalidation must not disappear behind a capacity/restart barrier.
      if (payload.membership) return this.sendOne(host, this.payload([], {}, undefined, payload.membership), 0, true);
      return Promise.resolve();
    }
    const parts = splitPayload(payload);
    for (const part of parts.slice(0, -1)) void this.sendOne(host, part, 0);
    return this.sendOne(host, parts[parts.length - 1]!, revision);
  }

  private accept(host: string, payload: ReplicaDelivery, receipt: ReplicaReceipt, revision: number): void {
    if (this.paused(host) || Object.keys(receipt.scopeRequired ?? {}).length) return;
    const missing = new Set(receipt.missing ?? []);
    for (const connection of this.connections.values()) {
      if (connection.host !== host) continue;
      if (missing.has(connection.id)) { this.drop(connection); this.connections.delete(connection.id); continue; }
      const work = payload.sockets[connection.id] as ScopedSocketWork | undefined;
      if (!work || work.subscriptionEpoch !== connection.epoch) continue;
      const watermark = work.watermark;
      if (watermark !== undefined) this.accepted.set(connection.id, Math.max(this.accepted.get(connection.id) ?? 0, watermark));
    }
    if (revision) this.options.delivered?.(revision);
  }

  private paused(host: string): boolean {
    return [this.recovering.get(host), this.fencing.get(host)].some((state) => state && !state.catchup);
  }

  /** Exactly one coalesced allowance per fresh external client/commit event.
   * Internal registration, error output, catch-up and timers never call this. */
  private retryBarriers(host: string): void {
    const recovery = this.recovering.get(host), fence = this.fencing.get(host);
    const state = recovery ?? fence;
    if (!state) return;
    if (state.pending) { state.owed = true; return; }
    if (recovery) this.requestRecovery(host);
    else this.requestScopeFence(host);
  }

  /** Fails `only` (connection id -> its initial requests), else every pending initial request of `host`'s sockets. */
  private failInitials(host: string, only?: Readonly<Record<string, InitialRequestRef[]>>): Promise<void> {
    const requests: Record<string, InitialRequestRef[]> = Object.create(null);
    if (only) Object.assign(requests, only);
    else for (const connection of this.connections.values()) if (connection.host === host && connection.initials.size) requests[connection.id] = [...connection.initials.values()];
    if (!Object.keys(requests).length) return Promise.resolve();
    // Normal admission only. A recovery-required/capacity/old-holder failure
    // stays explicitly undeliverable; it cannot bypass the shared byte fence.
    const payload: ReplicaDelivery = { v: REPLICA_DELIVERY_VERSION, instance: this.instance, shared: [], sockets: {},
      initialFailure: { v: 1, reason: "delivery-recovery-failed", requests: Object.fromEntries(Object.entries(requests)) } };
    return this.options.outlet.send(host, payload).then(receipt => {
      if (receipt?.initialFailureAck !== 1) throw new Error("GONVEX_DELIVERY_INITIAL_FAILURE_UNSUPPORTED");
      for (const [id, refs] of Object.entries(requests)) for (const ref of refs) {
        const connection = this.connections.get(id), current = connection?.initials.get(ref.generation);
        if (current?.epoch === ref.epoch && current.kind === ref.kind && current.id === ref.id && current.path === ref.path) connection!.initials.delete(ref.generation);
      }
    });
  }

  /**
   * X17t: `payload` is initial-only work this engine built and its own protocol check refuses (`initialDeliveryOnly`;
   * the outlet would refuse it too). That is a local invariant failure, not a lagging change feed: only the requests
   * this work answers are failed (`deliverInitialFailures`: the client gets their refusal and may open them again),
   * a subscription the work installed is uninstalled (its frames never reach the socket), and the holder keeps every
   * other replica. Holder recovery stays for transport and capacity failures, including of this marker.
   */
  private failInvalidInitial(host: string, payload: ReplicaDelivery): Promise<void> {
    const requests: Record<string, InitialRequestRef[]> = Object.create(null);
    for (const [id, work] of Object.entries(payload.sockets)) {
      const connection = this.connections.get(id);
      if (!connection || (work as ScopedSocketWork).subscriptionEpoch !== connection.epoch) continue;
      for (const subscription of Object.keys(work.opened ?? {})) this.remove(connection, subscription);
      const refs = new Map<number, InitialRequestRef>();
      for (const ref of [work.initialScope, ...(work.initialCompletions ?? []).map((c) => c.request)]) {
        const current = ref && connection.initials.get(ref.generation);
        if (current && current.epoch === ref.epoch && current.kind === ref.kind && current.id === ref.id && current.path === ref.path) refs.set(ref.generation, current);
      }
      if (refs.size) requests[id] = [...refs.values()];
    }
    const count = Object.values(requests).reduce((n, refs) => n + refs.length, 0);
    this.stats.initialInvariantFailures += 1;
    console.error(`delivery: invalid initial work for ${host} (initial-invariant): failing ${count} initial request(s), not the holder`);
    span("tenant.initialInvalid", { reason: "initial-invariant", requests: count });
    if (!count) return Promise.resolve();
    return this.failInitials(host, requests).catch((error) => {
      console.error(`delivery: initial failures for ${host} were not delivered`, error);
      this.requestRecovery(host);
    });
  }

  private async barrierFailed(host: string, state: HostBarrier, owners: Map<string, HostBarrier>, error: unknown): Promise<void> {
    if (owners.get(host) !== state) return;
    // Still single-flight while errors use the same ordered queue. Do not
    // clear suppression, advance progress, or spend another retry internally.
    try { await this.failInitials(host); }
    catch (failure) { console.error(`delivery: initial failures for ${host} remain undeliverable`, failure); }
    if (owners.get(host) !== state) return;
    state.pending = false; state.catchup = false; state.retryAt = Date.now() + 1000;
    console.error(`delivery: barrier for ${host} requires a fresh event`, error);
    if (state.owed) {
      state.owed = false;
      if (owners === this.recovering) this.requestRecovery(host);
      else this.requestScopeFence(host);
    }
  }

  private dropHost(host: string): void {
    this.undefer(host);
    for (const connection of this.connections.values()) if (connection.host === host) {
      this.stats.resets += connection.subscriptions.size;
      this.drop(connection);
      this.accepted.delete(connection.id);
    }
  }

  private captureRecoveryInitials(host:string,scopes?:Readonly<Record<string,number>>):RecoveryInitialCapture<Connection> {
    const entries=[...this.connections.values()].filter(connection=>connection.host===host
      &&(!scopes||(Object.hasOwn(scopes,connection.id)&&scopes[connection.id]===connection.epoch)))
      .map(connection=>({id:connection.id,owner:connection,epoch:connection.epoch,refs:connection.initials}));
    const capture=captureRecoveryInitials(entries);
    this.stats.recoveryInitialsOffered+=capture.offered;
    this.stats.recoveryInitialsOmitted+=capture.omitted;
    return capture;
  }
  private applyRecoveryInitialFacts(capture:RecoveryInitialCapture<Connection>,receipt:ReplicaReceipt):void {
    const cleanup=recoveryInitialCleanup(capture,receipt.initialCompletions,id=>{
      const connection=this.connections.get(id);
      return connection?{id,owner:connection,epoch:connection.epoch,refs:connection.initials}:undefined;
    });
    if(!cleanup){this.stats.recoveryInitialFactsRejected++;return;}
    // One synchronous validated plan; these processing facts grant NO progress.
    for(const {id,request} of cleanup)this.connections.get(id)!.initials.delete(request.generation);
    this.stats.recoveryInitialsCleared+=cleanup.length;
  }

  /** The challenge's authoritative epochs stamp EMPTY work only. */
  private requestScopeFence(host: string, supplied?: Readonly<Record<string, number>>): void {
    if (this.recovering.has(host) || this.fencing.get(host)?.pending) return;
    const state: HostBarrier = { pending: true, retryAt: 0, catchup: false };
    this.fencing.set(host, state);
    void this.options.serial(async () => {
      this.dropHost(host);
      this.options.outlet.discard(host);
      return { challenge: supplied ? Promise.resolve({ scopeRequired: supplied }) : this.options.outlet.send(host, this.payload([], {})) };
    }).then(async ({ challenge }) => {
      const challenged = await challenge;
      const scopes = challenged?.scopeRequired;
      if (!scopes) throw new Error("delivery scope challenge was not understood");
      const capture=this.captureRecoveryInitials(host,scopes);
      const sockets: Record<string, SocketWork> = {};
      for (const [id, epoch] of Object.entries(scopes)) {
        if (!Number.isSafeInteger(epoch) || epoch < 0) throw new Error("invalid delivery scope challenge");
        sockets[id] = { ops: [], subscriptionEpoch: epoch,
          ...(capture.requests[id]?{recoveryInitials:capture.requests[id]}:{}) } as ScopedSocketWork;
      }
      const receipt = await this.options.outlet.send(host, this.payload([], sockets));
      if (!receipt || Object.keys(receipt.scopeRequired ?? {}).length) throw new Error("delivery scope fence was not applied");
      const missing = new Set(receipt.missing ?? []);
      for (const [id, epoch] of Object.entries(scopes)) if (!missing.has(id) && receipt.scopeAck?.[id] !== epoch) throw new Error("delivery scope fence was not acknowledged");
      this.applyRecoveryInitialFacts(capture,receipt);
      await this.finishBarrier(host, state, this.fencing);
    }).catch(error => this.barrierFailed(host, state, this.fencing, error));
  }

  /** Catch-up is enqueued in one invocation turn; later normal sends stay behind its RPC acknowledgment. */
  private async finishBarrier(host: string, state: HostBarrier, owners: Map<string, HostBarrier>): Promise<void> {
    const catchup = await this.options.serial(async () => {
      if (owners.get(host) !== state) throw new Error("delivery barrier superseded");
      const result = await this.options.read((db) => {
        const ids = new Set([...this.connections.values()].filter((c) => c.host === host).map((c) => c.id));
        const frames = this.options.live?.applyFeedSnapshot(db, { kind: "reset" }, undefined, ids);
        const clock = readClock(sqlOf(db));
        const sockets: Record<string, SocketWork> = {};
        for (const id of ids) {
          const computed = this.options.live?.computedRevisions(id) ?? [];
          sockets[id] = { ops: (frames?.get(id) ?? []).map((text) => ["f", text] as const), subscriptionEpoch: this.connections.get(id)!.epoch, watermark: computed.length ? Math.min(...computed) : 0 } as ScopedSocketWork;
        }
        // Catch-up concerns only the freshly authorized known connections.
        // A global zero watermark would challenge unrelated quiet sockets.
        return { payload: Object.keys(sockets).length ? this.payload([], sockets) : undefined, revision: clock.revision };
      });
      // All actual receivers already acknowledged the real reset/rebuild.
      // With no remaining recipient/work, no receipt or progress is invented.
      if (!result.payload) return { ...result, receipt: undefined };
      const receipt = this.options.outlet.send(host, result.payload);
      // The outlet runs exactly one RPC per host: normals may now enqueue,
      // but cannot be delivered before catch-up was acknowledged. Floors stay
      // zero until the barrier's receipt resolves and ownership is cleared.
      state.catchup = true;
      for (const [id, queries] of [...this.deferredQueries]) {
        const own = queries.filter((query) => query.socket.host === host);
        if (!own.length) continue;
        this.deferredQueries.delete(id);
        for (const query of own) {
          if ((query.socket.subscriptionEpoch ?? 0) !== this.epochs.get(id)) continue;
          const replies = await this.options.read((db) => [query.snapshot(db)]);
          this.queryReply(query.socket, replies);
        }
        this.options.activity?.();
      }
      return { ...result, receipt };
    });
    if (!catchup.payload) {
      if (owners.get(host) === state) { owners.delete(host); this.kick(); }
      return;
    }
    const accepted = await catchup.receipt;
    if (!accepted || Object.keys(accepted.scopeRequired ?? {}).length) throw new Error("delivery catch-up was discarded or unscoped");
    if (owners.get(host) !== state) return;
    owners.delete(host);
    this.accept(host, catchup.payload, accepted, catchup.revision);
    this.kick();
  }

  private requestRecovery(host: string): void {
    const existing = this.recovering.get(host);
    if (existing?.pending) return;
    const state: HostBarrier = { pending: true, retryAt: 0, catchup: false };
    this.fencing.delete(host);
    this.recovering.set(host, state); // Suppress immediately, before the serialized reset job can run.
    void this.options.serial(async () => {
      this.dropHost(host);
      const capture=this.captureRecoveryInitials(host);
      const payload: RecoveryDelivery = { ...this.payload([], {}), recovery: { reason: "change-feed-lagged" },
        ...(capture.offered?{recoveryInitials:capture.requests}:{}) };
      if (this.options.outlet.reset) return { recovery: this.options.outlet.reset(host, payload),capture };
      this.options.outlet.discard(host);
      return { recovery: this.options.outlet.send(host, payload),capture };
    }).then(async ({ recovery,capture }) => {
      const receipt = await recovery as RecoveryReceipt | undefined;
      if (receipt?.recoveryAck !== 1) throw new Error("GONVEX_DELIVERY_RECOVERY_UNSUPPORTED");
      this.applyRecoveryInitialFacts(capture,receipt);
      await this.finishBarrier(host, state, this.recovering);
    }).catch(error => this.barrierFailed(host, state, this.recovering, error));
  }

  private sendOne(host: string, payload: ReplicaDelivery, revision: number, membershipOnly = false, first = false): Promise<void> {
    if (!membershipOnly && this.paused(host)) return Promise.resolve();
    if (invalidInitialWork(payload)) return this.failInvalidInitial(host, payload);
    this.stats.payloads += 1;
    const owners = new Map(Object.keys(payload.sockets).map(id => [id, this.connections.get(id)]));
    const outlet = this.options.outlet;
    return (first && outlet.sendFirst ? outlet.sendFirst(host, payload) : outlet.send(host, payload)).then((receipt) => {
      if (Object.keys(receipt?.scopeRequired ?? {}).length) { this.requestScopeFence(host, receipt!.scopeRequired); return; }
      if (!receipt) return; // discarded work certifies nothing
      const expected = new Map(Object.entries(payload.sockets).filter(([,work])=>work.initialCompletions?.length));
      const answered = receipt.initialCompletions ?? {};
      if (Object.keys(answered).some(id=>!expected.has(id))) throw new Error("unmatched initial completion receipt");
      const sockets: Record<string, SocketWork> = { ...payload.sockets };
      let initialProgress = true;
      for (const [id, work] of expected) {
        const offered = new Map(work.initialCompletions!.map(c=>[c.request.generation,c]));
        const statuses = answered[id];
        if (!Array.isArray(statuses) || statuses.length !== offered.size) throw new Error("GONVEX_INITIAL_COMPLETION_UNSUPPORTED");
        const seen = new Set<number>();
        let progress = true;
        const current = this.connections.get(id), sameOwner = !!current && current === owners.get(id) && current.epoch === work.subscriptionEpoch;
        for (const status of statuses) {
          const completion = offered.get(status.generation);
          if (!completion || seen.has(status.generation) || (status.status !== "enqueued" && status.status !== "obsolete")) throw new Error("invalid initial completion receipt");
          seen.add(status.generation);
          if (completion.outcome !== "accepted" || status.status !== "enqueued" || !sameOwner) progress = false;
        }
        if (!progress) {
          const {watermark:_watermark,...without}=work; sockets[id]=without; initialProgress=false;
        }
      }
      // No obsolete/refused completion may donate its watermark to another
      // accepted completion in a mixed/split initial payload.
      const {watermark:_global,...withoutGlobal}=payload;
      this.accept(host, initialProgress ? payload : {...withoutGlobal,sockets}, receipt, initialProgress ? revision : 0);
      for (const [id, work] of expected) {
        const current = this.connections.get(id);
        if (!current || current !== owners.get(id) || current.epoch !== work.subscriptionEpoch) continue;
        for (const completion of work.initialCompletions!) {
          const ref = current.initials.get(completion.request.generation);
          if (ref?.epoch === completion.request.epoch && ref.kind === completion.request.kind && ref.id === completion.request.id && ref.path === completion.request.path) current.initials.delete(ref.generation);
        }
      }
    }).catch((error) => {
      console.error(`delivery: payload to ${host} failed`, error);
      this.requestRecovery(host);
    });
  }


}

/**
 * X17t: `payload` carries initial work (an origin scope or initial completions) that the initial-only check refuses.
 * Marker payloads (initial failures, recovery) have their own checks and paths.
 */
function invalidInitialWork(payload: ReplicaDelivery): boolean {
  if (payload.initialFailure || payload.recovery) return false;
  if (!Object.values(payload.sockets).some((work) => work.initialScope || work.initialCompletions?.length)) return false;
  return !initialDeliveryOnly(payload);
}

/** lib.rs `membership_affects`: a `members` change in the access columns, by Member id and account id. */
function membershipChanges(transaction: FeedTransaction): { members: string[]; accounts: string[] } | undefined {
  const members = new Set<string>(), accounts = new Set<string>();
  for (const change of transaction.changes) {
    if (change.table !== "members") continue;
    if (!change.changedColumns.some((c) => c === "account_id" || c === "status" || c === "role" || c === "permissions" || c === "membership_revision")) continue;
    for (const row of [change.oldValue, change.newValue]) {
      if (!row || typeof row !== "object" || Array.isArray(row)) continue;
      if (typeof row.id === "string") members.add(row.id);
      if (typeof row.account_id === "string") accounts.add(row.account_id);
    }
  }
  return members.size || accounts.size ? { members: [...members], accounts: [...accounts] } : undefined;
}
