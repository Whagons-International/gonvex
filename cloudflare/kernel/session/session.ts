/**
 * One socket's session, placement-neutral (it runs the same in a gateway
 * object or a tenant object; `placement/` decides where sockets live).
 *
 * It reproduces the Rust socket loop (`rust/crates/runtime/src/lib.rs`
 * 1682-3860) for everything that is not a frame handler of another package:
 * `session.ready`, the frame boundary (size limits, the strict decoder, close
 * codes), `auth` in every branch, re-auth in place with subscription
 * preservation, client-contract gating, the pending-auth deadline,
 * revalidation, membership changes and liveness (0016 G0-6).
 *
 * State that must survive hibernation is the `SessionRecord`, kept in the
 * socket attachment (≤ 16 KiB, G0-9). It changes on auth and on the rare
 * timer-driven events, never per delivered frame.
 */
import { type Negotiated, NOTHING_NEGOTIATED, negotiate, sessionReadyFrame, type ReadyOptions } from "./capabilities";
import { decodeClientFrame, type AuthFrame, type ClientCapabilities, type ClientFrame, type Json } from "./decode";
import { replicaDirective, type ReplicaDirective } from "./directive";
import { AUTH_ERRORS, CLOSE, type CloseFrame, LIMITS, UNAUTHENTICATED, echoTrace, exceedsUtf8, frames } from "./protocol";
import {
  type Connection, type Failure, type ModuleInfo, NO_CONNECTION, type Ports, type RevalidationItem,
  type SocketView, type TenantRoute, type TenantSession, authErrorCode,
} from "./ports";
import { DEFAULT_PRESENCE_CONFIG, type PresenceConfig } from "../presence/hub";
import { type PresenceRecord, SocketPresence, type SupportRecord } from "../presence/socket";
import { type PresenceDelivery, resyncFrame } from "../presence/tenant";
import { handleServiceFrame, type ServiceCalls } from "../principals/frames";
import { serviceAuthResult, type ServiceGrant } from "../principals/grant";
import { SocketDelivery, type TrackedReplicas } from "../delivery/socket";
import { recoveryOf, type RecoverySocketView, type ScopedSocketWork } from "../delivery/recovery";
import { assertInitialState } from "./initial-state";
import { InitialAdmission } from "./initial-admission";
import { validRecoveryInitialRefs, sameInitialRef, initialCompletion, validInitialCompletions, validInitialRef, type InitialCompletion, type InitialCompletionStatus, type InitialRequestRef, type ReplicaDelivery, type SocketOp, type SocketWork, BUSY_MAX_ATTEMPTS, BUSY_MAX_WAIT_MS, busyReply, type BusyReply, isStaleScopeError } from "../delivery/protocol";
import { ADMISSION_MAX_AGE_MS } from "../public/config";
import { UNKNOWN_ADDRESS } from "../public/address";
import { ADMISSION_ERROR, frameCost, publicAdmissionErrors, publicLimitErrors, runsTenantCode } from "../public/frames";
import { type PublicGuard, validatePublicScope } from "../public/guard";
import type { SlotKind } from "../public/limiter";
import { allowCalls, type CallWindow, newWindow } from "../public/window";
import { type ErrorSessionRecord, SocketTelemetry, type TelemetryFrame, type TelemetryHostState, telemetryHostState } from "../telemetry/socket";
import { span } from "../delivery/spans";

export const SERVICE_TOKEN_PREFIX = "gvx_svc_";

/** Survives hibernation (socket attachment). */
export interface SessionRecord {
  v: 1;
  connectionId: string;
  openedAt: number;
  publicTransport: boolean;
  /** Close 1008 at this time unless an identity, tenant or service grant is established (null once cleared). */
  pendingUntil: number | null;
  connection: Connection;
  /** `tenant_session`: the data session, null for control-only sockets. */
  tenant: TenantSession | null;
  /** `connected_client_contract`, as decimal text (u64). */
  clientContract: string | null;
  /** Last completed publication delivered to this socket; retries survive hibernation. */
  publicationId?: string;
  negotiated: Negotiated;
  /** Public sockets: the (project, tenant) pinned by the first public auth. */
  publicScope: [string, string] | null;
  /** Next revalidation of `connection.authToken` (null: none). */
  revalidateAt: number | null;
  /** Highest revision delivered to this socket (or covered by its admission). */
  sentRevision: number;
  /** Last liveness frame sent (G0-6), for sockets restored after hibernation. */
  livenessAt: number;
  /** K14: this socket's presence state and subscription (what the tenant rebuilds from). */
  presence?: PresenceRecord | null;
  /** K14: the support session registered by this connection (repeat heartbeats answered from memory). */
  support?: SupportRecord | null;
  /** K14: last replica watermark sent since auth (Rust `sent_replica_revision`; 0 or absent: none). */
  watermark?: number;
  /** K17: set while the socket is a service-principal socket (`service_grant`); it then has no tenant session. */
  service?: ServiceGrant | null;
  /** K10: `scope` and `visibilityScope` of the replica directive sent at auth (snapshot metadata). */
  replica?: { scope: string; visibilityScope: string } | null;
  /** K10: bumped whenever the socket's subscriptions are dropped; the tenant discards older state. */
  subscriptionEpoch?: number;
  /** K10: this socket's Replica Collections (id → path) and the tenant instance serving them. */
  replicas?: TrackedReplicas;
  /** K22: successful live subscriptions, retained by the socket owner for tenant restarts. */
  liveQueries?: Record<string, Extract<ClientFrame, { type: "query.subscribe" }>>;
  /** Initial replies use ordered delivery and may arrive after dispatch returned. */
  pendingLiveQueries?: Record<string, Array<Extract<ClientFrame, { type: "query.subscribe" }> & { initialGeneration?: number }>>;
  /** Monotonic server authority, retained across hibernation/scope changes. */
  initialSequence?: number;
  initialRequests?: Record<string, InitialRequestRef>;
  replicaInstance?: string;
  pendingActions?: Record<string, string>;
  actionGenerations?: Record<string, number>;
  controlQueries?: Record<string, { request: Extract<ClientFrame, { type: "query.subscribe" }>; last: string }>;

  /** K16: the client address bucket (`CF-Connecting-IP`), the key of every per-address budget. */
  address?: string;
  /** K16: slots this socket holds in its address limiter (released on first auth and on close). */
  slots?: SlotKind[];
  /** K16: the per-connection call window of the public transport (starts when the socket opens). */
  publicWindow?: CallWindow;
  /** K16: public admission, created by the first public auth (`PublicAdmission`); a revoked one stays revoked. */
  admission?: { checkedAt: number; revoked: boolean } | null;
  /** K15: the error support session registered by this connection (repeat registers answered from memory). */
  errorSession?: ErrorSessionRecord | null;
  /** K15: `telemetry_device`, the last `auth` frame's `device` (at most 2 KiB of JSON; larger is not kept). */
  telemetryDevice?: Json | null;
  /** 0065/0069: tenants whose in-flight RPCs had an ambiguous failure/timeout; never terminally released on close. */
  ambiguousTenants?: string[];
}

/** Where frames go. The host maps it onto a hibernatable WebSocket. */
export interface SocketSink {
  send(text: string): void;
  /** Phase 2b: direct binary WLP1 WebSocket frame send (`ws.send(bytes)`), zero JSON decode/re-encode. */
  sendBinary?(bytes: Uint8Array): void;
  close(frame: CloseFrame): void;
}

export interface SessionHooks {
  /** Register this holder for project publications before acknowledging auth. */
  projectAuthenticated?(projectId: string): Promise<void>;
  /** X15: `projectAuthenticated`, then the module read that follows it, in one call. */
  projectAuthenticatedModule?(projectId: string): Promise<ModuleInfo | null>;
  /** Semantic recovery metadata changed; generic attachment writes never dirty it. */
  recoveryChanged?(): void;
  /** The tenant data session changed (feed subscription in Rust): placement registers the socket with the tenant. */
  tenantChanged?(previous: TenantSession | null, next: TenantSession | null): void;
  /** Subscriptions, opens and live queries were dropped (not preserved): owners reset their per-socket state. */
  subscriptionsReset?(): void;
  /** The record changed in a way that must survive hibernation. */
  persist?(): void;
  /**
   * X15: runs `fn` (synchronous) with this host's `persist()` calls coalesced into one write per socket at
   * its end, still in the same synchronous turn as every frame `fn` sent (the output gate holds them all).
   */
  batchPersists?<T>(fn: () => T): T;
  /** Keeps work started outside a frame (presence leave on close) alive (`ctx.waitUntil`). */
  waitUntil?(promise: Promise<unknown>): void;
  /** K16: the socket authenticated for the first time; its pending slot is freed (`pending_connection.take()`). */
  pendingCleared?(): void;
}

export interface SessionOptions {
  ports: Ports;
  ready: ReadyOptions;
  sink: SocketSink;
  hooks?: SessionHooks;
  /** Host id (gateway name) reported to ports. */
  host: string;
  now?: () => number;
  /** Module info cache shared by the host's sessions, invalidated on reload. */
  modules?: ModuleCache;
  /** Presence v2 settings (K14); defaults follow `ready.presence`. */
  presence?: PresenceConfig;
  /** K10: timers of the batch tick (defaults to `setTimeout`; the holder is awake while a batch is open). */
  timers?: SessionTimers;
  /** K16: public-function limits and budgets. Without it only the default payload cap applies. */
  publicGuard?: PublicGuard;
  /** K15: telemetry state shared by the host's sockets (rate-limit windows); default: one per session. */
  telemetry?: TelemetryHostState;
}

export interface SessionTimers {
  later(ms: number, fn: () => void): () => void;
}

/** X17: how long a host's watcher registration and module read stand in for another one at auth. */
export const REGISTERED_MS = 60_000;

/** Per-host cache of each project's active module (one RPC per project, refreshed on reload). */
export class ModuleCache {
  private entries = new Map<string, Promise<ModuleInfo | null>>();
  constructor(private ports: Ports) {}
  get(projectId: string): Promise<ModuleInfo | null> {
    if (!projectId) return Promise.resolve(null);
    let entry = this.entries.get(projectId);
    if (!entry) {
      entry = this.ports.modules.module(projectId).catch((error) => { this.entries.delete(projectId); throw error; });
      this.entries.set(projectId, entry);
    }
    return entry;
  }
  set(projectId: string, info: ModuleInfo | null): void { this.entries.set(projectId, Promise.resolve(info)); }

  /**
   * X17: the replica epoch of (project, database, module). Control derives it from the deployed manifest, whose module
   * hash covers the functions and schema the epoch hashes, so one read per module is enough; it was a serial Control
   * round trip (~34 ms on dev) in every tenant auth. A module without a hash, or a failed read, is not kept.
   */
  private readonly epochs = new Map<string, Promise<string>>();
  async epoch(projectId: string, databaseUrl: string): Promise<string> {
    const hash = (await this.get(projectId).catch(() => null))?.artifactHash;
    if (!hash) return this.ports.modules.epoch(projectId, databaseUrl);
    const key = `${projectId}\u0000${databaseUrl}\u0000${hash}`;
    let entry = this.epochs.get(key);
    if (!entry) {
      if (this.epochs.size >= 256) this.epochs.clear();
      entry = this.ports.modules.epoch(projectId, databaseUrl).catch((error) => { this.epochs.delete(key); throw error; });
      this.epochs.set(key, entry);
    }
    return entry;
  }
  /** A deploy changed the project's module: its epochs are read again. */
  invalidate(projectId: string): void {
    this.registered.delete(projectId);
    for (const key of [...this.epochs.keys()]) if (key.startsWith(`${projectId}\u0000`)) this.epochs.delete(key);
  }
  async refresh(projectId: string): Promise<ModuleInfo | null> {
    return this.refreshWith(projectId, () => this.ports.modules.module(projectId));
  }
  /** `refresh` with the read supplied (X15: one Control call that also registered the holder). */
  async refreshWith(projectId: string, read: () => Promise<ModuleInfo | null>): Promise<ModuleInfo | null> {
    const previous = this.entries.get(projectId);
    const info = await read();
    // An awaited reload can advance this cache while auth reads Control.
    if (this.entries.get(projectId) !== previous) return this.get(projectId);
    this.set(projectId, info);
    return info;
  }

  /**
   * X17: when this host registered as the project's watcher (and read its module) less than `REGISTERED_MS` ago, an
   * auth reuses that instead of another Control round trip (each auth waited 70-145 ms for it on dev). Publications
   * still reach the host as `moduleReloaded` (which drops this), a Control restart is caught by the host's watch
   * refresh, and a watcher Control dropped is registered again at most `REGISTERED_MS` later.
   */
  private readonly registered = new Map<string, number>();
  recentlyRegistered(projectId: string, now: number): boolean {
    const at = this.registered.get(projectId);
    return at !== undefined && now - at < REGISTERED_MS && this.entries.has(projectId);
  }
  noteRegistered(projectId: string, now: number): void { this.registered.set(projectId, now); }
}

class AuthTimeout extends Error {}
/** X07 BUG-5: queued work released because the socket's queue stalled and the socket closed. */
/** X07b: a frame's name in the stall log (type and path or paths; never arguments or tokens). */
function frameLabel(frame: ClientFrame): string {
  const f = frame as { type: string; path?: unknown; calls?: Array<{ path?: unknown }>; subscribes?: Array<{ path?: unknown }> };
  const paths = typeof f.path === "string" ? [f.path] : (f.calls ?? f.subscribes ?? []).map((c) => String(c.path)).slice(0, 4);
  return paths.length ? `${f.type} ${paths.join(",")}` : f.type;
}
class SessionStalled extends Error { constructor() { super("session stalled"); } }

export class Session {
  readonly record: SessionRecord;
  private readonly ports: Ports;
  private readonly sink: SocketSink;
  private readonly hooks: SessionHooks;
  private readonly ready: ReadyOptions;
  private readonly host: string;
  private readonly now: () => number;
  private readonly modules: ModuleCache;
  /** Frames are handled one at a time, in order, as the Rust loop does. */
  private queue: Promise<void> = Promise.resolve();
  private readonly actionWaiters = new Map<string, { result: Promise<string | null>; resolve(text: string | null): void; delivered: Promise<void>; done(error?: unknown): void }>();
  private queueDepth = 0;
  private queueActive = false;
  /** X07 BUG-5: when the item now holding the queue started (null: idle). */
  private queueActiveSince: number | null = null;
  /** X13i: how long the running queue item waited for its turn (dev spans only). */
  private turnWaitMs = 0;
  /** X07b: what holds the queue (frame type and path, or the internal task), for the stall log. */
  private activeLabel = "";
  private stallTimer: (() => void) | undefined;
  /** One release per waiting or running queue item; each is removed as its item starts or settles. */
  private readonly stallHandlers = new Set<() => void>();
  private stalledOut = false;
  closed = false;
  /** Last outbound frame time (memory only; `record.livenessAt` covers hibernation). */
  lastOutboundAt: number;
  /** Presence v2 on this socket (K14). */
  readonly presence: SocketPresence;
  /** K10: replica delivery on this socket (`replica.batch`, watermarks, instance resets). */
  readonly delivery: SocketDelivery;
  private readonly initialAdmission = new InitialAdmission();
  private sinkSequence = 0;
  private recoveryInitialFacts: {offered:ReadonlyMap<number,InitialRequestRef>; facts:Map<number,InitialCompletionStatus>} | undefined;
  private readonly timers: SessionTimers;
  private readonly publicGuard: PublicGuard | undefined;
  /** `GONVEX_PUBLIC_MAX_PAYLOAD_BYTES`. */
  private readonly payloadBytes: number;
  /** Error and performance telemetry on this socket (K15). */
  readonly telemetry: SocketTelemetry;
  /** 0065/0069: per-tenant in-flight RPC and ambiguity tracking for confirmed terminal release on close. */
  private readonly tenantActivity = new Map<string, { route: TenantRoute; inFlight: Set<Promise<void>>; ambiguous: boolean }>();

  private constructor(record: SessionRecord, options: SessionOptions) {
    this.record = record;
    assertInitialState(record);
    for (const key of ["initialRequests","liveQueries","pendingLiveQueries","pendingActions","actionGenerations","controlQueries","replicas"] as const) {
      if (record[key]) (record as unknown as Record<string,unknown>)[key] = Object.assign(Object.create(null),record[key]);
    }
    for (const ref of Object.values(record.initialRequests ?? {})) {
      const request = record.pendingLiveQueries?.[ref.id]?.find(r => r.initialGeneration === ref.generation);
      if (!this.initialAdmission.reserve(ref.generation, this.initialBytes(ref, request))) throw new Error("initial recovery admission exhausted");
    }
    this.ports = options.ports;
    this.sink = options.sink;
    this.hooks = options.hooks ?? {};
    this.ready = options.ready;
    this.host = options.host;
    this.now = options.now ?? Date.now;
    this.modules = options.modules ?? new ModuleCache(options.ports);
    this.lastOutboundAt = record.livenessAt;
    this.timers = options.timers ?? { later: (ms, fn) => { const t = setTimeout(fn, ms); return () => clearTimeout(t); } };
    this.delivery = new SocketDelivery({
      send: (text) => { const before = this.sinkSequence; this.send(text); return this.sinkSequence > before && !this.closed; },
      sendBinary: (bytes) => this.sendBinary(bytes),
      sendRaw: (text) => this.sendRaw(text),
      end: () => this.close(CLOSE.failed),
      envelope: () => {
        const tenant = this.record.tenant;
        return tenant ? { tenant: tenant.route.tenantId, class: deliveryClass(tenant) } : undefined;
      },
      now: () => this.now(),
      later: (ms, fn) => this.timers.later(ms, fn),
      batchFrames: () => this.record.negotiated.batchFrames,
      watermark: () => this.record.watermark ?? 0,
      setWatermark: (revision) => {
        this.record.watermark = revision;
        if (revision > this.record.sentRevision) this.record.sentRevision = revision;
      },
      tracked: () => (this.record.replicas ??= Object.create(null)),
      instance: () => this.record.replicaInstance ?? "",
      setInstance: (instance) => { this.record.replicaInstance = instance; },
      trackedChanged: () => { this.hooks.recoveryChanged?.(); this.hooks.persist?.(); },
    });
    this.delivery.batcher.enabled = record.negotiated.batchFrames;
    this.publicGuard = options.publicGuard;
    this.payloadBytes = options.publicGuard?.limits.payloadBytes ?? LIMITS.publicPayloadBytes;
    const presence = options.presence ?? { ...DEFAULT_PRESENCE_CONFIG, enabled: options.ready.presence };
    if (record.tenant && !record.tenant.anonymous) this.noteTenantRoute(record.tenant.route);
    const presencePorts = {
      control: this.ports.control,
      tenants: {
        dispatch: (view: SocketView, frame: { type: "presence.set"; state: string } | { type: "presence.subscribe"; id: string } | { type: "presence.unsubscribe" }) => this.dispatchTenant(view, frame),
        ...(this.ports.tenants?.presenceLeave ? { presenceLeave: this.ports.tenants.presenceLeave.bind(this.ports.tenants) } : {}),
      },
    };
    this.presence = new SocketPresence({
      record: this.record,
      view: () => this.view(),
      send: (text) => this.send(text),
      sendItem: (text) => this.sendItem(text),
      persist: () => this.hooks.persist?.(),
    }, presencePorts, presence, echoTrace);
    this.telemetry = new SocketTelemetry(
      { record: this.record, persist: () => this.hooks.persist?.() },
      this.ports.telemetry,
      options.telemetry ?? telemetryHostState({ presenceEnabled: presence.enabled, now: this.now }),
    );
  }

  /** A new socket: sends `session.ready` before anything else (A.1.2 step 1). */
  static open(options: SessionOptions & { connectionId: string; publicTransport: boolean; address?: string; slots?: SlotKind[] }): Session {
    const now = (options.now ?? Date.now)();
    const session = new Session({
      v: 1,
      connectionId: options.connectionId,
      openedAt: now,
      publicTransport: options.publicTransport,
      pendingUntil: now + LIMITS.authTimeoutMs,
      connection: NO_CONNECTION,
      tenant: null,
      clientContract: null,
      negotiated: NOTHING_NEGOTIATED,
      publicScope: null,
      revalidateAt: null,
      sentRevision: 0,
      livenessAt: now,
      address: options.address ?? UNKNOWN_ADDRESS,
      slots: options.slots ?? [],
      ...(options.publicTransport ? { publicWindow: newWindow(now) } : {}),
    }, options);
    session.send(sessionReadyFrame(options.ready));
    return session;
  }

  /** A socket restored after hibernation. */
  static restore(record: SessionRecord, options: SessionOptions): Session {
    return new Session(record, options);
  }

  /** The socket view handed to ports. */
  view(): SocketView {
    return {
      connectionId: this.record.connectionId,
      connection: this.record.connection,
      tenant: this.record.tenant,
      negotiated: this.record.negotiated,
      publicTransport: this.record.publicTransport,
      host: this.host,
      replica: this.record.replica ?? null,
      subscriptionEpoch: this.record.subscriptionEpoch ?? 0,
    };
  }

  // ---- inbound --------------------------------------------------------------

  /** Enqueues one inbound message; resolves when it has been handled. */
  receive(message: string | ArrayBuffer): Promise<void> {
    const run = () => (typeof message === "string" ? this.onText(message) : this.onBinary(message));
    // X07 BUG-5: a frame that finds the queue stuck closes the socket at once instead of waiting behind it.
    this.checkStall();
    return this.serialQuiet(run, "frame");
  }

  private async onBinary(bytes: ArrayBuffer): Promise<void> {
    if (this.closed) return;
    if (this.record.publicTransport && bytes.byteLength > this.payloadBytes) return this.close(CLOSE.publicTransportLimit);
    if (await this.updateRequiredBeforeFrame()) return;
    if (this.unscopedOrAnonymous() && bytes.byteLength > this.payloadBytes) return this.close(CLOSE.publicPayloadTooLarge);
    // Binary frames have no handler (lib.rs:3855).
  }

  private async onText(text: string): Promise<void> {
    if (this.closed) return;
    // The public transport's read limit fails before the handler sees the frame.
    if (this.record.publicTransport && exceedsUtf8(text, this.payloadBytes)) return this.close(CLOSE.publicTransportLimit);
    if (await this.updateRequiredBeforeFrame()) return;
    if (this.unscopedOrAnonymous() && exceedsUtf8(text, this.payloadBytes)) return this.close(CLOSE.publicPayloadTooLarge);
    const decoded = decodeClientFrame(text);
    if (!decoded.ok) return this.close(CLOSE.invalidFrame);
    const frame = decoded.frame;
    this.activeLabel = frameLabel(frame);
    // K17: a service socket accepts only its narrow set; `auth` takes the normal path (lib.rs:2570-2592).
    if (this.record.service && frame.type !== "auth") return this.serviceFrame(this.record.service, frame);
    if (frame.type === "auth" && frame.public !== this.record.publicTransport) {
      this.send(frames.authError(frame.id, AUTH_ERRORS.publicTransport, "transient"));
      return this.close(CLOSE.ended);
    }
    // K16, in Rust's order (lib.rs:2650-2722): a revoked admission ends the socket; the public transport's
    // call budgets; then the admission re-check (fresh before tenant code, at most 30 s old otherwise).
    if (this.record.admission?.revoked) return this.admissionRevoked();
    if (this.record.publicTransport && !await this.allowPublicCall(frameCost(frame, this.record.negotiated.nativeRows))) {
      for (const text of publicLimitErrors(frame)) this.send(text);
      return;
    }
    if (frame.type !== "auth" && this.record.admission && !await this.admitted(runsTenantCode(frame))) {
      for (const text of publicAdmissionErrors(frame)) this.send(text);
      // Rust breaks the loop: the socket ends without a close frame (kernel: 1000, as every such exit).
      return this.close(CLOSE.ended);
    }
    await this.dispatch(frame);
  }

  // ---- public functions (K16) ------------------------------------------------------

  /**
   * `PublicLimiter::allow`: the address window (in the address's limiter
   * object) and this connection's window are each charged when they have
   * room, independently; the call passes only when both had room.
   */
  private async allowPublicCall(cost: number): Promise<boolean> {
    const guard = this.publicGuard;
    if (!guard) return true;
    const address = await guard.allowAddress(this.record.address ?? UNKNOWN_ADDRESS, cost);
    const window = this.record.publicWindow ??= newWindow(this.record.openedAt);
    const connection = allowCalls(window, cost, guard.limits.connectionCalls, this.now());
    this.hooks.persist?.();
    return address && connection;
  }

  /**
   * `PublicAdmission::check` (public_functions.rs:253-273): re-reads the
   * pinned scope's admission when `fresh` or when the last check is 30 s old.
   * A failed check revokes the socket's admission for good.
   */
  private async admitted(fresh: boolean): Promise<boolean> {
    const admission = this.record.admission;
    const scope = this.record.publicScope;
    if (!admission || !scope) return true;
    if (admission.revoked) return false;
    if (fresh || this.now() - admission.checkedAt >= ADMISSION_MAX_AGE_MS) {
      if (!await validatePublicScope(this.ports.control, scope)) {
        admission.revoked = true;
        this.hooks.persist?.();
        return false;
      }
      admission.checkedAt = this.now();
      this.hooks.persist?.();
    }
    return true;
  }

  /** The revoked-admission exit (lib.rs:2046-2049, 2650-2662): `auth.error session-expired`, then the socket ends. */
  private admissionRevoked(): void {
    this.send(frames.authError("session-expired", ADMISSION_ERROR, "transient"));
    this.close(CLOSE.ended);
  }

  /** When the admission monitor next needs to re-check this socket (null: no public admission to watch). */
  admissionDueAt(): number | null {
    const admission = this.record.admission;
    if (this.closed || !admission || admission.revoked || !this.record.publicScope) return null;
    return admission.checkedAt + ADMISSION_MAX_AGE_MS;
  }

  /** The pinned public scope, for the host to batch monitor checks per scope. */
  publicScope(): readonly [string, string] | null { return this.record.publicScope; }

  /**
   * The monitor's result for this socket (`AdmissionMonitor`, every 30 s in
   * Rust; here the host's alarm, batched per scope). A frame that re-checked
   * in the meantime wins; a failed check revokes and ends the socket.
   */
  admissionMonitored(valid: boolean, now: number): Promise<void> {
    return this.serialQuiet(() => {
      const admission = this.record.admission;
      if (this.closed || !admission || admission.revoked || now - admission.checkedAt < ADMISSION_MAX_AGE_MS) return;
      if (valid) {
        admission.checkedAt = now;
        this.hooks.persist?.();
        return;
      }
      admission.revoked = true;
      this.hooks.persist?.();
      this.admissionRevoked();
    }, "admissionMonitored");
  }

  private unscopedOrAnonymous(): boolean {
    const unscoped = this.record.tenant === null && this.record.connection.identity === null && !this.record.service;
    return unscoped || this.record.tenant?.anonymous === true;
  }

  /** A.1.5 (b): before every frame while a tenant session exists. */
  private async updateRequiredBeforeFrame(): Promise<boolean> {
    if (!this.record.tenant) return false;
    const module = await this.modules.get(this.record.connection.projectId);
    if (module?.clientContract == null || this.record.clientContract === String(module.clientContract)) return false;
    this.send(frames.clientUpdateRequired(module.clientContract));
    this.close(CLOSE.ended);
    return true;
  }

  // ---- dispatch ----------------------------------------------------------------

  private async dispatch(frame: ClientFrame): Promise<void> {
    // Review r4608168740: a handler resumed after its socket closed (a stall) starts no further port call.
    if (this.closed) return;
    const tenant = this.record.tenant;
    const control = async (f: ClientFrame) => {
      const turnWaitMs = this.turnWaitMs, called = this.now();
      const replies = await this.forward(this.ports.control.dispatch(this.view(), f));
      span("gateway.control", { type: f.type, path: "path" in f && typeof f.path === "string" ? f.path : "", turnWaitMs, rpcMs: this.now() - called });
      if (f.type === "query.subscribe") {
        const reply = replies.map((text) => JSON.parse(text)).find((value) => value.type === "query.result");
        if (reply) { (this.record.controlQueries ??= Object.create(null))[f.id] = { request: f, last: JSON.stringify(reply.result) }; this.hooks.recoveryChanged?.(); }
      }
      if (f.type === "query.unsubscribe") { delete this.record.controlQueries?.[f.id]; this.hooks.recoveryChanged?.(); }
      this.hooks.persist?.();
    };
    const toTenant = async (f: ClientFrame) => { await this.forward(this.dispatchTenant(this.view(), f)); };
    switch (frame.type) {
      case "auth":
        if (frame.token !== undefined && !frame.public && frame.token.trim().startsWith(SERVICE_TOKEN_PREFIX)) return this.serviceAuth(frame);
        // Any other auth ends a service grant first, whatever its outcome (lib.rs:2797).
        this.record.service = null;
        return this.auth(frame);
      case "query.call":
        if (frame.scope === "control") return control(frame);
        if (tenant) {
          const replies = await this.forward(this.dispatchTenant(this.view(), frame));
          this.awaitWatermark(replies);
          return;
        }
        return this.send(frames.queryError(frame.id, frame.path, UNAUTHENTICATED.query));
      case "query.subscribe":
        if (frame.scope === "control") return control(frame);
        if (tenant) {
          const initial = this.beginInitial("query", frame.id, frame.path, frame);
          if (!initial) return;
          ((this.record.pendingLiveQueries ??= Object.create(null))[frame.id] ??= []).push({ ...frame, initialGeneration: initial.generation });
          this.hooks.recoveryChanged?.();
          this.hooks.persist?.();
          if (this.closed) return;
          await this.forward(this.dispatchTenant({ ...this.view(), initialRequests: [initial] }, frame), initial);
          return;
        }
        return this.send(frames.queryError(frame.id, frame.path, UNAUTHENTICATED.subscribe));
      case "query.subscribeMany":
        if (frame.subscribes.length > LIMITS.subscribeMany) return this.send(frames.queryError("", undefined, `query batch cannot contain more than ${LIMITS.subscribeMany} subscribes`));
        for (const subscribe of frame.subscribes) {
          if (this.closed) return;
          const one: ClientFrame = { type: "query.subscribe", ...subscribe };
          if (subscribe.scope === "control") await control(one);
          else if (tenant) await this.dispatch(one);
          else this.send(frames.queryError(subscribe.id, subscribe.path, UNAUTHENTICATED.subscribe));
        }
        return;
      case "query.unsubscribe":
        delete this.record.liveQueries?.[frame.id];
        delete this.record.pendingLiveQueries?.[frame.id];
        this.forgetInitials("query", frame.id);
        this.hooks.recoveryChanged?.();
        this.hooks.persist?.();
        if (tenant) await toTenant(frame);
        if (this.closed) return;
        await control(frame);
        return;
      case "reducer.call":
        return this.reducerCall(frame);
      case "reducer.callMany":
        if (frame.calls.length > LIMITS.callMany) return this.send(frames.reducerError("", undefined, `reducer batch cannot contain more than ${LIMITS.callMany} calls`, "rejected"));
        for (const call of frame.calls) {
          if (this.closed) return;
          // K16: public admission is re-read before each call of a batch (lib.rs:3378-3399).
          if (this.record.admission && !await this.admitted(true)) {
            this.send(frames.reducerError(call.id, call.path, ADMISSION_ERROR, "rejected"));
            continue;
          }
          await this.reducerCall({ type: "reducer.call", ...call });
        }
        // The failed check notified the connection loop, which then ends the socket.
        if (this.record.admission?.revoked && !this.closed) this.admissionRevoked();
        return;
      case "action.call":
        if (frame.scope === "control") return control(frame);
        if (tenant) {
          const turnWaitMs = this.turnWaitMs;
          if(!this.prepareAction(frame.id, frame.path))return;
          const called = this.now();
          const replies = await this.forward(this.dispatchTenant({ ...this.view(), actionGeneration: this.record.actionGenerations?.[frame.id] }, frame));
          span("gateway.call", { kind: "action", path: frame.path, turnWaitMs, rpcMs: this.now() - called });
          // Review r4608249098: no early return here. `finishAction` starts no port call and must run
          // on a closed socket too: it settles the waiter that a pending `actionFinished()` awaits.
          await this.finishAction(frame.id, replies.length > 0);
          return;
        }
        return this.send(frames.actionError(frame.id, frame.path, UNAUTHENTICATED.action, frame.trace));
      case "replica.open":
        if (tenant) {
          const initial = this.beginInitial("replica", frame.id, frame.path);
          if (!initial) return;
          this.forgetInitials("replica", frame.id, initial.generation);
          this.delivery.opening(frame.id, frame.path);
          if (this.closed) return;
          return this.forwardOpens(frame, [initial]);
        }
        return this.send(frames.replicaError(frame.id, frame.path, UNAUTHENTICATED.replica));
      case "replica.openMany":
      case "replica.bootstrap":
        if (frame.opens.length > LIMITS.openMany) return this.send(frames.replicaError(frame.type === "replica.bootstrap" ? frame.id : "", undefined, `replica batch cannot contain more than ${LIMITS.openMany} opens`));
        if (tenant) {
          const initials: InitialRequestRef[] = [], opens: typeof frame.opens[number][] = [];
          // X16: each open changes the recovery record; one write covers the whole frame (was one per open,
          // O(opens x subscriptions): 278 ms gateway CPU for a 42-open frame on dev -12). Same turn, same content.
          const register = () => {
            for (const open of frame.opens) {
              const initial = this.beginInitial("replica", open.id, open.path);
              if (!initial) continue;
              this.forgetInitials("replica", open.id, initial.generation);
              this.delivery.opening(open.id, open.path);
              initials.push(initial); opens.push(open);
            }
          };
          if (this.hooks.batchPersists) this.hooks.batchPersists(register); else register();
          if (this.closed || (frame.opens.length && !opens.length)) return;
          return this.forwardOpens({ ...frame, opens }, initials);
        }
        if (frame.type === "replica.bootstrap" && frame.opens.length === 0) {
          return this.send(frames.replicaError(frame.id, undefined, UNAUTHENTICATED.replica));
        }
        for (const open of frame.opens) this.send(frames.replicaError(open.id, open.path, UNAUTHENTICATED.replica));
        return;
      case "replica.snapshotAck":
        if (tenant && this.record.negotiated.nativeRows) return toTenant(frame);
        return this.send(frames.replicaError(frame.id, undefined, "native snapshot acknowledgements were not negotiated"));
      case "replica.close":
        this.forgetInitials("replica", frame.id);
        this.delivery.forget(frame.id);
        this.hooks.persist?.();
        if (tenant) return toTenant(frame);
        return;
      // K14: presence state is kept per socket and forwarded to the tenant object (kernel/presence).
      case "presence.set":
        return this.guard(this.presence.set(frame.state));
      case "presence.unsubscribe":
        return this.guard(this.presence.unsubscribe());
      case "presence.subscribe":
        return this.guard(this.presence.subscribe(frame.id));
      case "error.register":
      case "error.heartbeat":
      case "error.envelope":
      case "telemetry.event":
      case "telemetry.batch":
        // K15: handled next to the socket, with or without a tenant (the project decides); the store is the control object's.
        for (const text of await this.telemetry.handle(frame as TelemetryFrame)) this.send(text);
        return;
    }
  }

  /**
   * #554: replica opens go to the tenant advertising `acceptsBusy`. A tenant whose backlog is full (its flag on) answers
   * the opens it did not queue with one busy reply; they wait here, in this socket's ordered queue (so its later frames
   * keep their order behind them), and go again after the tenant's `retryAfterMs` (jittered) with the same initial
   * refs. After `BUSY_MAX_ATTEMPTS`, or at `BUSY_MAX_WAIT_MS` (2,000 ms) after the first refusal, whichever comes first,
   * they go without `acceptsBusy` and the tenant queues them (no retry sleeps past that deadline):
   * nothing waits for good, and the client sees no error, only a later snapshot. A tenant with the flag off never
   * answers busy, so this is one dispatch as before.
   */
  private async forwardOpens(first: Extract<ClientFrame, { type: "replica.open" | "replica.openMany" | "replica.bootstrap" }>, initials: readonly InitialRequestRef[]): Promise<void> {
    let frame: Extract<ClientFrame, { type: "replica.open" | "replica.openMany" | "replica.bootstrap" }> = first, refs = initials;
    const bootstrapId = first.type === "replica.bootstrap" ? first.id : undefined;
    const epoch = this.record.subscriptionEpoch ?? 0;
    let deadline: number | undefined; // the first refusal + BUSY_MAX_WAIT_MS
    for (let attempt = 0; ; attempt++) {
      const acceptsBusy = attempt < BUSY_MAX_ATTEMPTS && (deadline === undefined || this.now() < deadline);
      let busy: BusyReply | undefined;
      // A resend (attempt > 0) is marked: the tenant gives it no fresh-event allowance for recovery barriers (#557 R2).
      const view = { ...this.view(), initialRequests: refs, ...(acceptsBusy ? { acceptsBusy: true } : {}), ...(attempt > 0 ? { busyRetry: true } : {}) } as SocketView;
      await this.forward(this.dispatchTenant(view, frame), refs, acceptsBusy ? (reply) => { busy = reply; } : undefined);
      if (!busy || this.closed) return;
      const held = new Set((busy as BusyReply).ids);
      const list = frame.type === "replica.open" ? [frame] : frame.opens;
      const opens: typeof list = [], kept: InitialRequestRef[] = [];
      list.forEach((open, index) => { if (held.has(open.id)) { opens.push(open); if (refs[index]) kept.push(refs[index]!); } });
      if (!opens.length) return;
      span("gateway.busy", { held: opens.length, attempt, retryAfterMs: (busy as BusyReply).retryAfterMs });
      deadline ??= this.now() + BUSY_MAX_WAIT_MS;
      // The wait never runs past the deadline: the attempt at the deadline goes without `acceptsBusy`.
      const wait = Math.min(Math.max(10, Math.round((busy as BusyReply).retryAfterMs * (0.75 + Math.random() / 2))), Math.max(0, deadline - this.now()));
      await new Promise<void>((resolve) => { this.timers.later(wait, resolve); });
      // A subscription reset meanwhile (re-auth, discard) cleared these opens with every other; the client reopens.
      if (this.closed || (this.record.subscriptionEpoch ?? 0) !== epoch || !this.record.tenant) return;
      frame = bootstrapId !== undefined ? { type: "replica.bootstrap", id: bootstrapId, opens } : { type: "replica.openMany", opens };
      refs = kept;
    }
  }

  private async forward(reply: Promise<string[]>, initial?: InitialRequestRef | readonly InitialRequestRef[], busy?: (reply: BusyReply) => void): Promise<string[]> {
    let out: string[];
    try {
      out = await reply;
    } catch (error) {
      console.error("session: port call failed", error);
      this.close(CLOSE.failed);
      return [];
    }
    if (busy) {
      // #554: the tenant's busy reply is for this gateway only, never for the client.
      const held = busyReply(out);
      if (held) { busy(held); out = out.filter((text) => busyReply([text]) === undefined); }
    }
    const origins = initial ? (Array.isArray(initial) ? [...initial] : [initial as InitialRequestRef]) : [];
    // X15: an openMany reply completes many initials in this one synchronous loop; one recovery write covers them.
    const sendAll = () => {
      for (const text of out) {
        const at=origins.findIndex(ref=>!!initialCompletion(ref,["f",text],0));
        const ref=at<0?undefined:origins.splice(at,1)[0];
        this.send(text,ref?initialCompletion(ref,["f",text],0):undefined);
      }
    };
    if (this.hooks.batchPersists) this.hooks.batchPersists(sendAll); else sendAll();
    return out;
  }

  /** A port call made by a presence handler: a failure closes the socket, as `forward` does. */
  private async guard(work: Promise<void>): Promise<void> {
    try {
      await work;
    } catch (error) {
      console.error("session: port call failed", error);
      this.close(CLOSE.failed);
    }
  }

  /** One Reducer call, with presence's in-memory answers first (`call_reducer_with_presence`, K14). */
  private async reducerCall(call: Extract<ClientFrame, { type: "reducer.call" }>): Promise<void> {
    if (this.closed) return;
    const tenant = this.record.tenant;
    if (call.scope !== "control" && !tenant) {
      return this.send(frames.reducerError(call.id, call.path, UNAUTHENTICATED.reducer, "unauthenticated", call.trace));
    }
    const short = this.presence.shortCircuit(call);
    if (short) {
      for (const text of short.frames) this.send(text);
      if (short.after) await this.guard(short.after());
      return;
    }
    const turnWaitMs = this.turnWaitMs, called = this.now();
    const replies = await this.forward(call.scope === "control" ? this.ports.control.dispatch(this.view(), call) : this.dispatchTenant(this.view(), call));
    // X13i: gateway side of one Reducer call: queue turn, then the port call (deferral + hops + tenant) to send.
    span("gateway.call", { kind: "reducer", path: call.path, turnWaitMs, rpcMs: this.now() - called });
    if (call.scope !== "control") this.awaitWatermark(replies);
    if (!this.closed) await this.guard(this.presence.afterCall(call, replies));
  }

  /** A feed item: inside a `replica.batch` envelope when the socket negotiated batch frames (A.4 row 6). */
  private sendItem(text: string): void {
    const tenant = this.record.tenant;
    if (!this.record.negotiated.batchFrames || !tenant) return this.send(text);
    // Presence rides in the open batch: sent at once unless it already holds row changes (delivery.rs push_item).
    this.delivery.batcher.presence(text);
  }

  /**
   * A durable call result whose watermark did not come with it waits for the
   * feed's: the batch that carries it is sent at once (lib.rs `batcher.urgent`).
   */
  private awaitWatermark(replies: readonly string[]): void {
    if (!this.record.negotiated.batchFrames || replies.some((text) => text.startsWith('{"type":"replica.watermark"'))) return;
    for (const text of replies) {
      let revision: number | undefined;
      const match = /"committedRevision":(\d+)/.exec(text);
      if (match && (text.startsWith('{"type":"reducer.result"') || text.startsWith('{"type":"action.result"'))) revision = Number(match[1]);
      else if (text.startsWith('{"type":"query.result"') && text.includes('"found":true')) {
        try {
          const result = (JSON.parse(text) as { path?: string; result?: { found?: boolean; cursor?: { revision?: number } } });
          if (result.path === "__gonvex.reducerReceipt" && result.result?.found === true) revision = result.result.cursor?.revision;
        } catch { /* not a receipt */ }
      }
      if (revision !== undefined && revision > (this.record.watermark ?? 0)) this.delivery.batcher.urgent(revision);
    }
  }

  /** K10: one replica delivery from the tenant object. Applied at once, ahead of frames still being handled. */
  replicaDelivery(payload: ReplicaDelivery, work: SocketWork | undefined): readonly InitialCompletionStatus[] {
    if (work?.recoveryInitials!==undefined) throw new Error("recovery initial offers require empty bootstrap");
    if (work && !validInitialCompletions(work)) throw new Error("invalid initial completion metadata");
    const obsolete = () => (work?.initialCompletions ?? []).map(c => ({ generation: c.request.generation, status: "obsolete" as const }));
    if (this.closed || !this.record.tenant || this.record.tenant.anonymous) return obsolete();
    const epoch = (work as ScopedSocketWork | undefined)?.subscriptionEpoch;
    if (work && epoch === undefined) {
      // Older senders cannot certify the auth scope of their queued work.
      this.close({ code: 1012, reason: "delivery scope requires reconnect" });
      return obsolete();
    }
    if (work && epoch !== (this.record.subscriptionEpoch ?? 0)) return obsolete();
    if (!work) {
      // An unscoped holder-wide watermark is never an auth-scope certificate.
      if (this.record.replicaInstance && this.record.replicaInstance !== payload.instance) this.close({ code: 1012, reason: "delivery scope requires reconnect" });
      return [];
    }
    if(work.initialScope){
      const ref=work.initialScope;
      if(!validInitialRef(ref)||ref.epoch!==epoch||work.initialCompletions?.some(c=>!sameInitialRef(c.request,ref)))throw new Error("invalid initial origin scope");
      const pending=ref.kind==="query"?this.record.pendingLiveQueries?.[ref.id]?.some(request=>request.initialGeneration===ref.generation&&request.path===ref.path):this.record.replicas?.[ref.id]===ref.path;
      if(!validInitialRef(ref)||!this.currentInitial(ref)||!pending)return obsolete();
      if(!work.ops.length)return [];
    }
    if(work.initialCompletions?.length&&work.initialCompletions.every(c=>c.outcome==="refused")&&work.initialCompletions.length===work.ops.length){
      const statuses:InitialCompletionStatus[]=[];
      for(const completion of work.initialCompletions){
        if(!this.currentInitial(completion.request)){statuses.push({generation:completion.request.generation,status:"obsolete"});continue;}
        const op=work.ops[completion.opIndex]!;
        if(op[0]!=="f")throw new Error("invalid initial refusal operation");
        const before=this.sinkSequence;this.send(op[1],completion);
        if(this.sinkSequence===before||this.closed)throw new Error("initial refusal was not accepted by the socket");
        statuses.push({generation:completion.request.generation,status:"enqueued"});
        if(completion.request.kind==="replica")this.delivery.forget(completion.request.id);
      }
      return statuses;
    }
    if(!work.initialScope&&(work.opened||work.ops.some(op=>op[0]==="f"&&/^\{"type":"replica\.snapshot(?:Page)?"/.test(op[1]))))throw new Error("GONVEX_INITIAL_DELIVERY_UNSUPPORTED");
    const previous = this.record.replicaInstance ?? "";
    const completions = new Map((work.initialCompletions ?? []).map(c => [c.opIndex, c]));
    const ops: SocketOp[] = [], applied: InitialCompletion[] = [], statuses: InitialCompletionStatus[] = [];
    const obsoleteIds = new Set<string>();
    for (let index = 0; index < work.ops.length; index++) {
      const op: SocketOp = work.ops[index]!;
      const completion = completions.get(index);
      if (completion && !this.currentInitial(completion.request)) {
        statuses.push({ generation: completion.request.generation, status: "obsolete" }); obsoleteIds.add(completion.request.id); continue;
      }
      if (op[0] === "f" && /^\{"type":"query\.(result|progress|error)"/.test(op[1])) {
        const id: string | undefined = /^\{"type":"query\.(?:result|progress|error)","id":("(?:[^"\\]|\\.)*")/.exec(op[1])?.[1];
        const key = id ? JSON.parse(id) as string : undefined;
        if (key !== undefined && !this.record.liveQueries?.[key] && !this.record.pendingLiveQueries?.[key]) continue;
        if (!completion && key !== undefined && this.record.pendingLiveQueries?.[key]?.length && /,"reason":"initial",/.test(op[1])) throw new Error("GONVEX_INITIAL_COMPLETION_UNSUPPORTED");
      }
      if (completion) applied.push({ ...completion, opIndex: ops.length });
      ops.push(op);
    }
    if (work.ops.length && !ops.length) return statuses;
    const initialProgress = !(work.initialCompletions?.length) || (statuses.length === 0 && applied.every(c => c.outcome === "accepted"));
    const { watermark: _globalWatermark, ...withoutGlobal } = payload;
    const { watermark: _ownWatermark, ...withoutOwn } = work;
    const filtered = { ...(initialProgress ? work : withoutOwn), ops, initialCompletions: applied,
      ...(work.opened ? {opened:Object.fromEntries(Object.entries(work.opened).filter(([id])=>!obsoleteIds.has(id)))} : {}),
      ...(work.removed ? {removed:work.removed.filter(id=>!obsoleteIds.has(id))} : {}) };
    this.delivery.apply(initialProgress ? payload : withoutGlobal, filtered, index => {
      const completion = applied.find(c => c.opIndex === index);
      if (!completion || !this.currentInitial(completion.request) || this.closed || epoch !== (this.record.subscriptionEpoch ?? 0)) return;
      const op = ops[index]!;
      statuses.push({ generation: completion.request.generation, status: "enqueued" });
      this.trackQueryReply(op[0] === "f" ? op[1] : op[0] === "r" ? op[3].replace(/^(\{"type":"replica.ready","id":)("(?:[^"\\]|\\.)*")/, (_match, prefix: string) => prefix + JSON.stringify(op[1])) : "", completion);
    });
    if (statuses.length !== (work.initialCompletions?.length ?? 0)) throw new Error("initial completion was not accepted by the socket");
    if (previous && previous !== payload.instance && Object.keys(this.record.liveQueries ?? {}).length) {
      const epoch = this.record.subscriptionEpoch ?? 0;
      const recover = async () => {
        if (this.closed || epoch !== (this.record.subscriptionEpoch ?? 0)) return;
        for (const request of Object.values(this.record.liveQueries ?? {})) {
          const replies = await this.dispatchTenant({ ...this.view(), queryRecovery: true } as RecoverySocketView, request);
          if (this.closed || epoch !== (this.record.subscriptionEpoch ?? 0)) return;
          await this.forward(Promise.resolve(replies.filter((text) => !text.startsWith('{"type":"query.progress"')).map((text) => text.replace('"reason":"initial"', '"reason":"reconnect"'))));
        }
      };
      const next = this.serial(recover).catch((error) => console.error("session: live-query resubscribe failed", error));
      this.hooks.waitUntil?.(next);
    }
    this.record.livenessAt = this.lastOutboundAt;
    return statuses;
  }

  /** 0056: resolves only after reset frames and real live-query rebuilds completed on this socket. */
  recoverReplica(tenantId: string, payload: ReplicaDelivery): Promise<readonly InitialCompletionStatus[] | undefined> {
    const epoch = this.record.subscriptionEpoch ?? 0;
    return this.serialRecovery(async () => {
      if (this.closed || epoch !== (this.record.subscriptionEpoch ?? 0) || this.record.tenant?.route.tenantId !== tenantId) throw new Error("delivery recovery scope changed");
      const recovery = recoveryOf(payload);
      if (!recovery) throw new Error("recovery marker is required");
      await this.verifyRecoveryAuth(tenantId, epoch);
      await this.observeRecoveryScope(tenantId, epoch);
      return this.collectRecoveryInitials(payload.recoveryInitials?.[this.record.connectionId],async()=>{
        this.delivery.recover(payload.instance, recovery.reason);
        await this.rebuildLiveQueries(tenantId, epoch);
        await this.verifyRecoveryAuth(tenantId, epoch);
        this.hooks.persist?.();
      });
    }, "recoverReplica");
  }

  /** 0061: a returned epoch can authorize only this EMPTY bootstrap, never retained data. */
  bootstrapReplica(tenantId: string, payload: ReplicaDelivery, work: SocketWork): Promise<readonly InitialCompletionStatus[] | undefined> {
    const epoch = (work as ScopedSocketWork).subscriptionEpoch;
    if (payload.scopeFence !== 1 || epoch === undefined || work.ops.length || work.watermark !== undefined || work.opened || work.removed
      || payload.shared.length || payload.watermark !== undefined || payload.membership || work.initialCompletions?.length || work.initialScope) return Promise.reject(new Error("delivery bootstrap must contain only empty scoped work"));
    return this.serialRecovery(async () => {
      this.requireRecoveryScope(tenantId, epoch);
      await this.verifyRecoveryAuth(tenantId, epoch);
      await this.observeRecoveryScope(tenantId, epoch);
      return this.collectRecoveryInitials(work.recoveryInitials,async()=>{
        this.delivery.recover(payload.instance, "change-feed-reset");
        await this.rebuildLiveQueries(tenantId, epoch);
        await this.verifyRecoveryAuth(tenantId, epoch);
        this.requireRecoveryScope(tenantId, epoch);
        this.hooks.persist?.();
      });
    }, "bootstrapReplica");
  }

  /** Facts come only from the existing accepted terminal send callback below.
   * Absent active history and unrebuilt replicas remain omitted/UNKNOWN. */
  private async collectRecoveryInitials(refs:readonly InitialRequestRef[]|undefined,run:()=>Promise<void>):Promise<readonly InitialCompletionStatus[]|undefined> {
    if(refs===undefined){await run();return undefined;}
    if(!validRecoveryInitialRefs(refs)||this.recoveryInitialFacts)throw new Error("invalid/concurrent recovery initial offer");
    const offered=new Map(refs.filter(ref=>this.currentInitial(ref)).map(ref=>[ref.generation,Object.freeze({...ref})]));
    const collector={offered,facts:new Map<number,InitialCompletionStatus>()};
    this.recoveryInitialFacts=collector;
    try {await run();return [...collector.facts.values()];}
    finally {if(this.recoveryInitialFacts===collector)this.recoveryInitialFacts=undefined;}
  }

  private requireRecoveryScope(tenantId: string, epoch: number): void {
    if (this.closed || epoch !== (this.record.subscriptionEpoch ?? 0) || this.record.tenant?.route.tenantId !== tenantId) throw new Error("delivery recovery scope changed");
  }

  /** Register this actual authorized Session view through the existing normal
   * tenant handler. Returned challenge epochs never supply identity or data. */
  private async observeRecoveryScope(tenantId: string, epoch: number): Promise<void> {
    this.requireRecoveryScope(tenantId, epoch);
    const replies = await this.dispatchTenant({ ...this.view(), queryRecovery: true } as RecoverySocketView, { type: "replica.openMany", opens: [] });
    this.requireRecoveryScope(tenantId, epoch);
    if (replies.length) throw new Error("delivery scope registration was refused");
  }

  private async verifyRecoveryAuth(tenantId: string, epoch: number): Promise<void> {
    this.requireRecoveryScope(tenantId, epoch);
    const item = this.revalidationItem();
    if (!item || !(await this.ports.control.revalidate([item]))[0]) {
      this.close({ code: 1012, reason: "session recovery requires reconnect" });
      throw new Error("delivery recovery authorization changed");
    }
    this.requireRecoveryScope(tenantId, epoch);
  }

  private async rebuildLiveQueries(tenantId: string, epoch: number): Promise<void> {
      const requests = [
        ...Object.entries(this.record.liveQueries ?? {}).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([, request]) => ({ request, pending: false })),
        ...Object.entries(this.record.pendingLiveQueries ?? {}).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).flatMap(([, pending]) => pending.map((request) => ({ request, pending: true }))),
      ];
      for (const { request, pending } of requests) {
        this.requireRecoveryScope(tenantId, epoch);
        const replies = await this.dispatchTenant({ ...this.view(), queryRecovery: true } as RecoverySocketView, request);
        this.requireRecoveryScope(tenantId, epoch);
        for (const text of replies) {
          const initial = pending ? this.record.initialRequests?.[String((request as { initialGeneration?: number }).initialGeneration)] : undefined;
          const result = text.replace('"reason":"initial"', '"reason":"reconnect"');
          this.send(result, initial ? initialCompletion(initial, ["f", result], 0) : undefined);
          if (text.startsWith('{"type":"query.error"')) throw new Error("live query recovery was refused");
        }
      }
  }

  /** Processing acknowledgment only: no instance/scope/revision authority. */
  failReplicaInitials(tenantId: string, refs: readonly InitialRequestRef[]): Promise<void> {
    if (!Array.isArray(refs) || !refs.every(validInitialRef)) return Promise.reject(new Error("invalid initial request references"));
    return this.serialQuiet(() => {
      if (this.closed || this.record.tenant?.route.tenantId !== tenantId) return;
      for (const ref of refs) {
        if (!this.currentInitial(ref)) continue;
        if (ref.kind === "query") {
          const request = this.record.pendingLiveQueries?.[ref.id]?.find(request => request.initialGeneration === ref.generation && request.path === ref.path);
          if (!request) continue;
        } else if (this.record.replicas?.[ref.id] !== ref.path) continue;
        // send() removes exactly this correlation only after the real sink
        // accepted it. A throw retains it for an explicit idempotent retry.
        this.send(ref.kind === "query" ? frames.queryError(ref.id, ref.path, "subscription delivery recovery failed")
          : frames.replicaError(ref.id, ref.path, "subscription delivery recovery failed"), { request: ref, opIndex: 0, outcome: "refused" });
        if (this.currentInitial(ref)) throw new Error("initial failure could not be admitted to the socket");
      }
    }, "failReplicaInitials");
  }

  /** K06 ControlChanged; refreshes stay behind the socket's auth/call queue. */
  controlChanged(projectId: string, reason: "control-change" | "presence-change" = "control-change"): Promise<void> {
    const run = async () => {
      if (this.closed || this.record.connection.projectId !== projectId) return;
      for (const subscription of Object.values(this.record.controlQueries ?? {}).sort((a, b) => a.request.id < b.request.id ? -1 : a.request.id > b.request.id ? 1 : 0)) {
        if (this.closed) return;
        const request = subscription.request;
        if (reason === "presence-change" && request.path !== "control.support.listTenants") continue;
        const replies = await this.ports.control.dispatch(this.view(), { ...request, type: "query.call" });
        for (const text of replies) {
          const frame = JSON.parse(text);
          if (frame.type === "query.result") {
            const value = JSON.stringify(frame.result);
            if (value === subscription.last) continue;
            subscription.last = value;
            frame.reason = reason;
          }
          this.send(JSON.stringify(frame));
        }
      }
      this.hooks.persist?.();
    };
    return this.serialQuiet(run, "controlChanged");
  }

  private prepareAction(id: string, path: string): boolean {
    let resolve!: (text: string | null) => void, done!: (error?: unknown) => void;
    const result = new Promise<string | null>((r) => { resolve = r; });
    const delivered = new Promise<void>((r, reject) => { done = error => error ? reject(error) : r(); });
    // A direct inline call has no callback awaiting this promise.
    void delivered.catch(() => {});
    const generation = (this.record.initialSequence ?? 0) + 1;
    if (!Number.isSafeInteger(generation)) { this.send(frames.actionError(id,path,"Action request generation exhausted; reconnect")); return false; }
    this.record.initialSequence = generation;
    (this.record.actionGenerations ??= Object.create(null))[id] = generation;
    this.actionWaiters.set(id, { result, resolve, delivered, done });
    (this.record.pendingActions ??= Object.create(null))[id] = path;
    this.hooks.recoveryChanged?.();
    this.hooks.persist?.();
    if (this.closed) throw new Error("Action correlation publication failed");
    return true;
  }
  private async finishAction(id: string, immediate: boolean): Promise<void> {
    const waiter = this.actionWaiters.get(id);
    let accepted = immediate || this.closed, failure: unknown;
    try {
      if (!immediate && !this.closed && waiter) {
        const text = await waiter.result;
        if (text !== null && !this.closed) { this.send(text); this.awaitWatermark([text]); accepted = !this.closed; }
        else accepted = true; // terminal socket/scope abandonment
      }
    } catch (error) { failure = error; throw error; }
    finally {
      this.actionWaiters.delete(id);
      if (accepted) {
        delete this.record.pendingActions?.[id]; delete this.record.actionGenerations?.[id];
        this.hooks.recoveryChanged?.(); this.hooks.persist?.();
      }
      waiter?.done(failure);
    }
  }
  /** The result RPC settles only after enqueue or authoritative obsolescence.
   * A failed sink preserves the correlation for the tenant's durable retry. */
  async actionFinished(id: string, path: string, epoch: number, text: string, generation?: number): Promise<"enqueued" | "obsolete"> {
    const applicable = () => !this.closed && epoch === (this.record.subscriptionEpoch ?? 0)
      && this.record.pendingActions?.[id] === path && this.record.actionGenerations?.[id] === generation;
    if (!applicable()) return "obsolete";
    if (generation === undefined) throw new Error("Action reply generation unsupported");
    const waiter = this.actionWaiters.get(id);
    if (waiter) { waiter.resolve(text); await waiter.delivered; return this.closed ? "obsolete" : "enqueued"; }
    let enqueued = false;
    await this.serialQuiet(() => {
      if (!applicable()) return;
      this.send(text);
      if (this.closed) return;
      this.awaitWatermark([text]);
      delete this.record.pendingActions![id]; delete this.record.actionGenerations![id];
      this.hooks.recoveryChanged?.(); this.hooks.persist?.();
      enqueued = true;
    });
    return enqueued ? "enqueued" : "obsolete";
  }

  private noteTenantRoute(route: TenantRoute): { route: TenantRoute; inFlight: Set<Promise<void>>; ambiguous: boolean } {
    const id = route.tenantId;
    let entry = this.tenantActivity.get(id);
    if (!entry) {
      entry = { route, inFlight: new Set(), ambiguous: Boolean(this.record.ambiguousTenants?.includes(id)) };
      this.tenantActivity.set(id, entry);
    } else {
      entry.route = route;
    }
    return entry;
  }

  private markTenantAmbiguous(route: TenantRoute): void {
    const entry = this.noteTenantRoute(route);
    entry.ambiguous = true;
    if (!this.closed) {
      const list = this.record.ambiguousTenants ??= [];
      if (!list.includes(route.tenantId)) {
        list.push(route.tenantId);
        this.hooks.persist?.();
      }
    }
  }

  private trackTenantRpc<T>(route: TenantRoute, promise: Promise<T>): Promise<T> {
    const entry = this.noteTenantRoute(route);
    let done!: () => void;
    const tracker = new Promise<void>((resolve) => { done = resolve; });
    entry.inFlight.add(tracker);
    return promise.then(
      (value) => { entry.inFlight.delete(tracker); done(); return value; },
      (error) => {
        // A socket that closes mid-request bumps the epoch first, so the tenant may refuse the frame it overtook.
        // That answer is definite: calling it ambiguous kept the closed connection's authority charge for good.
        if (!isStaleScopeError(error)) this.markTenantAmbiguous(route);
        entry.inFlight.delete(tracker);
        done();
        throw error;
      },
    );
  }

  private dispatchTenant(view: SocketView, frame: ClientFrame): Promise<string[]> {
    const tenant = view.tenant;
    const promise = this.ports.tenants.dispatch(view, frame);
    if (!tenant || tenant.anonymous) return promise;
    return this.trackTenantRpc(tenant.route, promise);
  }

  /** The socket's subscriptions are gone (re-auth without preservation, discard, reload, close): tell the tenant. */
  private resetSubscriptions(previous: TenantSession | null, terminal = false): Promise<void> {
    this.record.subscriptionEpoch = (this.record.subscriptionEpoch ?? 0) + 1;
    const epoch = this.record.subscriptionEpoch;
    this.record.liveQueries = Object.create(null);
    this.record.pendingLiveQueries = Object.create(null);
    this.record.initialRequests = Object.create(null);
    this.initialAdmission.clear();
    this.record.pendingActions = Object.create(null);
    this.record.actionGenerations = Object.create(null);
    this.record.controlQueries = Object.create(null);
    this.record.replicaInstance = "";
    this.hooks.recoveryChanged?.();
    // forget() publishes synchronously through trackedChanged. The new epoch
    // and its entire semantic book must agree before that recovery write;
    // pending old-epoch initials are invalid even during a scope transition.
    this.delivery.forget();
    if (!terminal) {
      if (!previous || previous.anonymous || !this.ports.tenants?.connectionReset) return Promise.resolve();
      const work = this.trackTenantRpc(
        previous.route,
        this.ports.tenants.connectionReset(previous.route, this.record.connectionId, epoch),
      ).catch((error) => console.error("session: tenant reset notice failed", error));
      this.hooks.waitUntil?.(work);
      return work;
    }
    if (previous && !previous.anonymous) this.noteTenantRoute(previous.route);
    if (!this.tenantActivity.size) return Promise.resolve();
    const connectionId = this.record.connectionId;
    const immediate: Array<Promise<void>> = [];
    for (const entry of this.tenantActivity.values()) {
      const route = entry.route;
      const canRelease = Boolean(this.ports.tenants?.connectionRelease) && !entry.ambiguous && !this.stalledOut;
      if (!canRelease) {
        if (!this.ports.tenants?.connectionReset) continue;
        const resetWork = this.ports.tenants.connectionReset(route, connectionId, epoch)
          .catch((error) => console.error("session: tenant reset notice failed", error));
        this.hooks.waitUntil?.(resetWork);
        immediate.push(resetWork);
        continue;
      }
      if (entry.inFlight.size === 0) {
        const releaseWork = this.ports.tenants.connectionRelease!(route, connectionId, epoch)
          .catch((error) => console.error("session: tenant release notice failed", error));
        this.hooks.waitUntil?.(releaseWork);
        immediate.push(releaseWork);
        continue;
      }
      const snapshot = [...entry.inFlight];
      const resetWork = this.ports.tenants?.connectionReset
        ? this.ports.tenants.connectionReset(route, connectionId, epoch)
            .catch((error) => {
              entry.ambiguous = true;
              console.error("session: tenant reset notice failed", error);
            })
        : Promise.resolve();
      this.hooks.waitUntil?.(resetWork);
      immediate.push(resetWork);
      const deferredRelease = Promise.all([...snapshot, resetWork]).then(async () => {
        if (entry.ambiguous || this.stalledOut || entry.inFlight.size > 0) return;
        await this.ports.tenants.connectionRelease!(route, connectionId, epoch);
      }).catch((error) => console.error("session: deferred tenant release notice failed", error));
      this.hooks.waitUntil?.(deferredRelease);
    }
    return immediate.length ? Promise.all(immediate).then(() => {}) : Promise.resolve();
  }

  // ---- auth ----------------------------------------------------------------------

  /**
   * `gvx_svc_` tokens (K17, lib.rs:2730-2790). The socket drops whatever
   * session it had; with a grant it is bound to one project and tenant, its
   * pending deadline clears and it has no tenant session or change feed.
   * Every refusal is `auth.error` code `transient`; a refused socket stays
   * pending. A control port without `authenticateService` refuses every
   * service credential.
   */
  private async serviceAuth(frame: AuthFrame): Promise<void> {
    const port = this.ports.control;
    let grant: ServiceGrant | null = null;
    let error: string = AUTH_ERRORS.serviceInvalid;
    if (port.authenticateService) {
      const deadline = this.record.pendingUntil ?? this.now() + LIMITS.authTimeoutMs;
      try {
        const outcome = await withDeadline(port.authenticateService(frame.token!, frame.project, frame.tenant), deadline - this.now());
        if (outcome.ok) grant = outcome.grant;
        else error = outcome.error;
      } catch (failure) {
        if (!(failure instanceof AuthTimeout)) console.error("session: service auth failed", failure);
        return this.close(CLOSE.failed);
      }
      if (this.closed) return;
    }
    this.leavePresence();
    this.discardScope();
    this.record.clientContract = null;
    this.record.connection = grant ? { ...NO_CONNECTION, projectId: grant.route.projectId } : NO_CONNECTION;
    this.record.service = grant;
    if (grant && this.record.pendingUntil !== null) {
      this.record.pendingUntil = null;
      // K16: a service grant takes the pending slot too (`pending_connection.take()`, lib.rs:2765-2767).
      this.hooks.pendingCleared?.();
    }
    this.hooks.persist?.();
    this.send(grant ? frames.authResult(frame.id, serviceAuthResult(grant) as Json) : frames.authError(frame.id, error, "transient"));
    this.reportConnection();
  }

  /** One frame on a service socket (`handle_service_frame`); a failed port call closes the socket, as `forward` does. */
  private async serviceFrame(grant: ServiceGrant, frame: ClientFrame): Promise<void> {
    const action = frame.type === "action.call" && frame.scope !== "control" ? frame : null;
    if (action&&!this.prepareAction(action.id, action.path))return;
    let out: string[] | null;
    try {
      out = await handleServiceFrame(this.serviceCalls(), grant, frame);
    } catch (error) {
      console.error("session: service call failed", error);
      if (action) await this.finishAction(action.id, true);
      return this.close(CLOSE.failed);
    }
    for (const text of out ?? []) this.send(text);
    if (action) await this.finishAction(action.id, (out?.length ?? 0) > 0);
  }

  private serviceCalls(): ServiceCalls {
    const { control, tenants } = this.ports;
    return {
      control: (grant, path, args) => control.serviceCall
        ? control.serviceCall(grant, path, args)
        : Promise.resolve({ ok: false, error: AUTH_ERRORS.storeUnavailable }),
      tenant: (grant, call) => tenants.serviceCall
        ? tenants.serviceCall(grant, call.kind === "action" ? { ...call, reply: { host: this.host, connectionId: this.record.connectionId, epoch: this.record.subscriptionEpoch ?? 0, id: call.id, path: call.path, generation: this.record.actionGenerations?.[call.id] } } : call)
        : Promise.resolve({ ok: false, error: `project ${JSON.stringify(grant.route.projectId)} has no active TypeScript module` }),
    };
  }

  /** X15: an `auth`'s holder registration + module read, started by `authenticate` (see `auth`). */
  private publication: { projectId: string; refreshed: Promise<ModuleInfo | null> } | undefined;

  private publish(projectId: string): Promise<ModuleInfo | null> {
    if (this.modules.recentlyRegistered(projectId, this.now())) return this.modules.get(projectId);
    // The entry `authenticate` reads (artifactHash) exists first, so this read replaces it, as a refresh after it did.
    this.modules.get(projectId).catch(() => {});
    const started = this.now();
    const refreshed = this.modules.refreshWith(projectId, () => this.hooks.projectAuthenticatedModule!(projectId));
    refreshed.then(() => this.modules.noteRegistered(projectId, started), () => {}); // awaited by `auth`; a failed auth must not leave it unhandled
    return refreshed;
  }

  /** X17: wall-time parts of the current auth (spans only; time-only, no identifiers). */
  private authTimes: { sessionMs?: number; epochMs?: number } = {};

  private async auth(frame: AuthFrame): Promise<void> {
    const record = this.record;
    const authStarted = this.now(), authTurnWaitMs = this.turnWaitMs;
    this.authTimes = {};
    const tenantRequest = controlAuthTenant(frame.controlOnly, frame.capabilities, frame.tenant);
    const deadline = record.pendingUntil ?? this.now() + LIMITS.authTimeoutMs;
    let outcome: { response: AuthResponse; connection: Connection };
    this.publication = undefined;
    let early: Session["publication"];
    try {
      outcome = await withDeadline(this.authenticate(frame, tenantRequest), deadline - this.now());
    } catch (error) {
      if (!(error instanceof AuthTimeout)) console.error("session: auth failed", error);
      // lib.rs:2809: the loop breaks and the socket closes without a frame.
      return this.close(CLOSE.failed);
    }
    // Only this auth's own `authenticate` can have started it (frames are handled one at a time).
    early = this.publication as Session["publication"]; // set by `authenticate` while awaited
    this.publication = undefined;
    if (this.closed) return;
    const { response, connection } = outcome;
    // lib.rs:2826: every auth drops the connection's presence (with grace); the client re-announces.
    this.leavePresence();

    const anonymous = connection.tenant?.anonymous ? connection.tenant : null;
    if (anonymous) {
      const scope: [string, string] = [connection.projectId, anonymous.route.tenantId];
      if (record.publicScope && (record.publicScope[0] !== scope[0] || record.publicScope[1] !== scope[1])) {
        this.send(frames.authError(response.ok ? response.id : "", AUTH_ERRORS.publicScopeFixed, "transient"));
        return this.close(CLOSE.publicScopeFixed);
      }
      if (!record.publicScope) {
        record.publicScope = scope;
        // K16: the admission this auth just read starts the 30 s cache (`PublicAdmission::new`).
        record.admission = { checkedAt: this.now(), revoked: false };
      }
    }
    if ((connection.identity || connection.tenant) && record.pendingUntil !== null) {
      record.pendingUntil = null;
      this.hooks.pendingCleared?.();
    }
    record.clientContract = frame.clientContract === undefined ? null : frame.clientContract.toString();

    const authenticatedAt = this.now();
    let module = await this.modules.get(connection.projectId);
    if (response.ok && this.hooks.projectAuthenticated) {
      try {
        if (this.hooks.projectAuthenticatedModule) {
          // X15: registration and the module read are one Control call, started as soon as the session was known.
          const refreshed = early?.projectId === connection.projectId ? early.refreshed : this.publish(connection.projectId);
          module = await withDeadline(refreshed, deadline - this.now());
          if (this.closed) return;
        } else {
          await withDeadline(this.hooks.projectAuthenticated(connection.projectId), deadline - this.now());
          if (this.closed) return;
          module = await withDeadline(this.modules.refresh(connection.projectId), deadline - this.now());
        }
        // Refresh only a result that carries the hash: Rust omits it for a tokenless control-only auth.
        if ("artifactHash" in response.result) response.result.artifactHash = module?.artifactHash ?? "";
      } catch {
        return this.close(CLOSE.failed);
      }
    }
    if (module?.clientContract != null && !frame.controlOnly && connection.tenant && record.clientContract !== String(module.clientContract)) {
      this.send(frames.clientUpdateRequired(module.clientContract));
      return this.close(CLOSE.ended);
    }
    if (frame.controlOnly && response.ok) {
      delete response.result.replica;
      delete response.result.localIdentity;
    }
    record.negotiated = negotiate(frame.capabilities, this.ready.presence, {
      packedPages: this.ready.packedPages,
      edgeSessionToken: this.ready.edgeSessionToken,
      bulkBootstrap: this.ready.bulkBootstrap,
    });
    this.delivery.authenticated(record.negotiated.batchFrames);
    // lib.rs:2932 `telemetry_device = device.clone()` (K15), kept only while it fits the attachment comfortably.
    record.telemetryDevice = frame.device !== undefined && JSON.stringify(frame.device).length <= 2048 ? (frame.device as unknown as Json) : null;
    const next = frame.controlOnly ? null : connection.tenant;
    const preserved = !frame.controlOnly && record.tenant !== null && preserveScope(record.connection, connection, frame.capabilities);
    if (preserved) {
      if (response.ok) response.result.subscriptionsPreserved = true;
    } else {
      this.hooks.subscriptionsReset?.();
      this.resetSubscriptions(record.tenant);
    }
    const directive = response.ok ? response.result.replica : undefined;
    record.replica = directive && typeof directive === "object" ? { scope: String((directive as ReplicaDirective).scope), visibilityScope: String((directive as ReplicaDirective).visibilityScope) } : null;
    const previous = record.tenant;
    record.tenant = next;
    if (next && !next.anonymous) this.noteTenantRoute(next.route);
    record.connection = connection;
    record.revalidateAt = connection.authToken ? this.now() + LIMITS.revalidateMs : null;
    if (next && !preserved) record.sentRevision = next.admissionRevision;
    if (!preserved) record.watermark = 0;
    if (!sameRoute(previous, next) || (previous?.anonymous ?? false) !== (next?.anonymous ?? false)) this.hooks.tenantChanged?.(previous, next);
    this.hooks.persist?.();
    this.send(response.ok ? frames.authResult(response.id, response.result as Json) : frames.authError(response.id, response.error, response.code));
    this.reportConnection();
    span("gateway.auth", { kind: frame.public ? "public" : frame.token === undefined ? (frame.controlOnly ? "control-anon" : "anon") : frame.controlOnly ? "control" : "tenant",
      ok: response.ok, turnWaitMs: authTurnWaitMs, totalMs: this.now() - authStarted, authenticateMs: authenticatedAt - authStarted,
      publishWaitMs: this.now() - authenticatedAt, ...this.authTimes });
  }

  /** `authenticate` (lib.rs:4475-4780). */
  private async authenticate(frame: AuthFrame, tenant: string | undefined): Promise<{ response: AuthResponse; connection: Connection }> {
    const { id, controlOnly } = frame;
    const control = this.ports.control;
    const project = nonBlank(frame.project);
    const token = nonBlank(frame.token);
    const fail = (error: string, code: string = "transient") => ({ response: { ok: false as const, id, error, code }, connection: NO_CONNECTION });
    const failed = (failure: Failure, prefix = "") => fail(prefix + failure.message, authErrorCode(failure.kind));
    const artifactHash = async (projectId: string) => (await this.modules.get(projectId))?.artifactHash ?? "";

    if (frame.public) {
      const requestedTenant = tenant?.trim();
      const route = !token && !controlOnly && project && requestedTenant ? await control.resolvePublicTenant(project, requestedTenant) : undefined;
      if (!route?.ok) return fail(AUTH_ERRORS.publicUnavailable);
      const r = route.value;
      const result = { projectId: r.projectId, tenantId: r.tenantId, accountId: "", public: true, artifactHash: await artifactHash(r.projectId) };
      return { response: { ok: true, id, result }, connection: { ...NO_CONNECTION, projectId: r.projectId, tenant: anonymousSession(r) } };
    }
    if (controlOnly && !token) {
      if (!project) return fail(AUTH_ERRORS.projectRequired);
      const found = await control.project(project);
      if (!found.ok) return failed(found);
      return { response: { ok: true, id, result: { projectId: project, accountId: "", tenantId: "" } }, connection: { ...NO_CONNECTION, projectId: project } };
    }
    if (!token) return fail(AUTH_ERRORS.sessionRequired);
    if (token.startsWith("gvx_imp_") || token.startsWith("gvx_dev_")) {
      if (controlOnly && tenant === undefined) return fail(AUTH_ERRORS.developerNeedsTenant);
      const grant = await control.authenticateImpersonation(token, project, tenant, this.record.connectionId);
      if (!grant.ok) return failed(grant, "impersonation grant is invalid, expired, revoked, or already used: ");
      const { session, grantId, actorAccountId, reconnectToken } = grant.value;
      const replica = controlOnly ? null : await this.directive(session);
      const result: Record<string, unknown> = {
        projectId: session.identity.projectId, accountId: session.identity.account.id, tenantId: session.route.tenantId,
        impersonationId: grantId, impersonatorId: actorAccountId, developerSessionToken: reconnectToken,
        localIdentity: localIdentity(session, true), artifactHash: await artifactHash(session.identity.projectId), replica,
      };
      return {
        response: { ok: true, id, result },
        connection: { projectId: session.identity.projectId, identity: session.identity, tenant: session, impersonationId: grantId, authToken: reconnectToken },
      };
    }
    if (controlOnly && tenant === undefined) {
      const identity = await control.loadSessionIdentity(token, project);
      if (!identity.ok) return failed(identity);
      const projectId = identity.value.projectId;
      const result = { projectId, accountId: identity.value.account.id, tenantId: "", artifactHash: await artifactHash(projectId) };
      return { response: { ok: true, id, result }, connection: { projectId, identity: identity.value, tenant: null, impersonationId: "", authToken: token } };
    }
    const sessionStarted = this.now();
    const wantEdgeToken = this.ready.edgeSessionToken === true
      && frame.capabilities?.edgeSessionToken === 1
      && !token.startsWith("wlt1.");
    const authenticated = wantEdgeToken
      ? await control.authenticateSession(token, project, tenant, { mintEdgeToken: true })
      : await control.authenticateSession(token, project, tenant);
    this.authTimes.sessionMs = this.now() - sessionStarted;
    if (!authenticated.ok) return failed(authenticated);
    const session = authenticated.value;
    // X15: the holder registration + module read (`auth` awaits it) overlaps the replica epoch read below.
    if (this.hooks.projectAuthenticatedModule && this.hooks.projectAuthenticated) {
      this.publication = { projectId: session.identity.projectId, refreshed: this.publish(session.identity.projectId) };
    }
    const result: Record<string, unknown> = {
      projectId: session.identity.projectId, accountId: session.identity.account.id, tenantId: session.route.tenantId,
      artifactHash: await artifactHash(session.identity.projectId),
      replica: controlOnly ? null : await this.directive(session),
      localIdentity: localIdentity(session, false),
      ...(authenticated.edgeToken ? { edgeToken: authenticated.edgeToken } : {}),
      ...(authenticated.edgeTokenExpiresAt !== undefined ? { edgeTokenExpiresAt: authenticated.edgeTokenExpiresAt } : {}),
    };
    return {
      response: { ok: true, id, result },
      connection: { projectId: session.identity.projectId, identity: session.identity, tenant: session, impersonationId: "", authToken: token },
    };
  }

  /** `module.replica_directive(...)`, or null when the project has no active module (`module.filter`). */
  private async directive(session: TenantSession) {
    const module = await this.modules.get(session.identity.projectId);
    if (!module) return null;
    const epochStarted = this.now();
    const epoch = await this.modules.epoch(session.identity.projectId, session.route.databaseUrl);
    this.authTimes.epochMs = this.now() - epochStarted;
    return replicaDirective({
      projectId: session.identity.projectId, tenantId: session.route.tenantId, accountId: session.identity.account.id,
      permissions: session.member.permissions, epoch,
    });
  }

  /** Drops the tenant scope and everything subscribed under it. */
  private discardScope(): void {
    const previous = this.record.tenant;
    this.leavePresence();
    this.record.watermark = 0;
    this.hooks.subscriptionsReset?.();
    this.resetSubscriptions(previous);
    this.record.tenant = null;
    this.record.revalidateAt = null;
    if (previous) this.hooks.tenantChanged?.(previous, null);
    this.reportConnection();
  }

  private reportConnection(closed = false): void {
    if (!this.ports.control.connectionState) return;
    // tenantControl can retain a Control connection's tenant while tenant-data
    // dispatch intentionally has no tenant session (Rust's count uses the former).
    const tenant = this.record.connection.tenant;
    const state = closed ? null : { projectId: this.record.connection.projectId, tenantId: tenant?.anonymous ? "" : tenant?.route.tenantId ?? "",
      authenticated: !!this.record.connection.identity || (!!tenant && !tenant.anonymous), ...(this.record.support ? { supportSessionId: this.record.support.sessionId } : {}) };
    const work = this.ports.control.connectionState(this.record.connectionId, state).catch((error) => console.error("session: connection report failed", error));
    this.hooks.waitUntil?.(work);
  }

  // ---- events from the host --------------------------------------------------------

  /** `presence_hub.reset`: the tenant drops this connection's presence with grace (K14). */
  private leavePresence(): void {
    const work = this.presence.leave(this.record.tenant);
    this.hooks.waitUntil?.(work);
  }

  /** Runs `fn` after the frames already queued, in the socket's order. */
  private serial<T>(fn: () => T | Promise<T>, label = "internal"): Promise<T> {
    this.queueDepth++;
    const enqueued = this.now();
    const waiting = this.abandonable();
    const run = async () => {
      waiting.dispose();
      if (this.stalledOut) { this.queueDepth--; throw new SessionStalled(); }
      this.queueActive = true;
      this.queueActiveSince = this.now();
      this.turnWaitMs = this.queueActiveSince - enqueued;
      this.activeLabel = label;
      this.stallTimer = this.timers.later(LIMITS.stallMs, () => { this.stallTimer = undefined; this.checkStall(); });
      const active = this.abandonable();
      try {
        // X07 BUG-5: an item whose port call never settles must not hold the socket forever. The
        // abandoned `fn` may still resume; every multi-step handler re-checks `closed` before its
        // next port call, and nothing is sent on a closed socket.
        return await Promise.race([fn(), active.promise.then((): never => { throw new SessionStalled(); })]);
      } finally {
        active.dispose();
        this.queueActive = false; this.queueActiveSince = null; this.queueDepth--;
        this.stallTimer?.(); this.stallTimer = undefined;
      }
    };
    const next = Promise.race([this.queue, waiting.promise]).then(run, run);
    this.queue = next.then(() => {}, () => {});
    return next;
  }

  /** Settles when the queue is abandoned. `dispose` drops the handler, so settled items leave nothing behind. */
  private abandonable(): { promise: Promise<void>; dispose(): void } {
    let release!: () => void;
    const promise = new Promise<void>((resolve) => { release = resolve; });
    if (this.stalledOut) release(); else this.stallHandlers.add(release);
    return { promise, dispose: () => { this.stallHandlers.delete(release); } };
  }

  /** Test seam (review r4608168745): stall handlers held by waiting or running items. */
  pendingStallHandlers(): number { return this.stallHandlers.size; }

  /** `serial` for work whose callers only need it settled: a stalled, closed socket releases it quietly. */
  private serialQuiet(fn: () => void | Promise<void>, label?: string): Promise<void> {
    return this.serial(fn, label).catch((error) => { if (!(error instanceof SessionStalled)) throw error; });
  }

  /** `serial` for recovery: a socket closed by a stall is a changed scope to the tenant's delivery. */
  private serialRecovery<T>(fn: () => Promise<T>, label?: string): Promise<T> {
    return this.serial(fn, label).catch((error) => { throw error instanceof SessionStalled ? new Error("delivery recovery scope changed") : error; });
  }

  /**
   * X07 BUG-5 (Rust closes a silent or stuck connection too: presence liveness 4000, send stall RST).
   * When the item holding this socket's ordered queue has run for `LIMITS.stallMs`, the socket closes
   * with `CLOSE.stalled` (the SDK reconnects and re-authenticates) and everything queued behind the item
   * is released. Before this, one port call that never settled (during a publication, while Control or
   * a tenant was being replaced) left an open socket that answered nothing: no `auth.result`, no close.
   */
  checkStall(now: number = this.now()): boolean {
    if (this.closed || !this.queueActive || this.queueActiveSince === null || now - this.queueActiveSince < LIMITS.stallMs) return false;
    console.error("session: ordered queue stalled; closing the socket", { item: this.activeLabel, stalledMs: now - this.queueActiveSince, queued: this.queueDepth });
    this.stalledOut = true;
    this.close(CLOSE.stalled);
    const handlers = [...this.stallHandlers];
    this.stallHandlers.clear();
    for (const release of handlers) release();
    return true;
  }


  /** X01/0054: authoritative quiescent drain check; never interrupts or replays a call. */
  gatewayDrain(): { closed: boolean; blocked?: "inflight" | "direct-action" | "queued" } {
    if (this.closed) return { closed: true };
    if (this.queueActive) return { closed: false, blocked: "inflight" };
    if (this.queueDepth) return { closed: false, blocked: "queued" };
    if (Object.keys(this.record.pendingActions ?? {}).length) return { closed: false, blocked: "direct-action" };
    // This synchronous turn is between serialized events; every accepted feed item precedes the close.
    this.delivery.batcher.flush();
    this.close({ code: 1012, reason: "gateway capacity rebalance" });
    return { closed: true };
  }

  /** The pending-auth deadline passed (A.1.8). */
  deadline(now: number): Promise<void> {
    return this.serialQuiet(() => {
      if (!this.closed && this.record.pendingUntil !== null && now >= this.record.pendingUntil) this.close(CLOSE.authDeadline);
    }, "deadline");
  }

  /** The item this socket contributes to a revalidation round, if any. */
  revalidationItem(): RevalidationItem | null {
    const c = this.record.connection;
    if (this.closed || !c.authToken) return null;
    return {
      connectionId: this.record.connectionId, projectId: c.projectId, token: c.authToken, impersonationId: c.impersonationId,
      accountId: c.identity?.account.id ?? "",
      ...(this.record.tenant ? { tenantId: this.record.tenant.route.tenantId, memberId: this.record.tenant.member.id } : {}),
    };
  }

  /** Result of a revalidation round for this socket (lib.rs:2044-2083). */
  revalidated(valid: boolean, now: number): Promise<void> {
    return this.serialQuiet(() => {
      if (this.closed || !this.record.connection.authToken) return;
      if (valid) {
        this.record.revalidateAt = now + LIMITS.revalidateMs;
        this.hooks.persist?.();
        return;
      }
      this.discardScope();
      this.record.connection = NO_CONNECTION;
      this.hooks.persist?.();
      this.send(frames.authError("session-expired", AUTH_ERRORS.expired, "transient"));
    }, "revalidated");
  }

  /** The session's own Member changed in a commit (C.4 item 5a): discard, then the commit's watermark. */
  membershipChanged(revision: number): Promise<void> {
    return this.serialQuiet(() => {
      if (this.closed || !this.record.tenant) return;
      this.discardScope();
      this.hooks.persist?.();
      this.send(frames.authError("membership-changed", AUTH_ERRORS.membershipChanged, "transient"));
      this.send(frames.replicaWatermark(revision));
    }, "membershipChanged");
  }

  /** `RuntimeEvent::ModuleReloaded` for this socket's project (A.1.5 c). */
  moduleReloaded(module: ModuleInfo | null): Promise<void> {
    return this.serialQuiet(() => {
      if (this.closed) return;
      if (module?.publicationId && this.record.publicationId === module.publicationId) return;
      this.hooks.subscriptionsReset?.();
      this.resetSubscriptions(this.record.tenant);
      if (module?.clientContract != null && this.record.tenant && this.record.clientContract !== String(module.clientContract)) {
        this.send(frames.clientUpdateRequired(module.clientContract));
        return this.close(CLOSE.ended);
      }
      this.send(frames.systemReload(module?.artifactHash));
      if (module?.publicationId) this.record.publicationId = module.publicationId;
      // A query-only reset has no delivery.forget() publication callback.
      // Persist it even when this event has no deduplication identity.
      this.hooks.persist?.();
    }, "moduleReloaded");
  }

  /** Frames from the tenant for this socket (delivery); `revision` covers them. */
  deliver(texts: readonly string[], revision: number): Promise<void> {
    return this.serialQuiet(() => {
      if (this.closed) return;
      for (const text of texts) this.send(text);
      if (revision > this.record.sentRevision) this.record.sentRevision = revision;
      if (revision > (this.record.watermark ?? 0)) this.record.watermark = revision;
    }, "deliver");
  }

  /**
   * Phase 2b: sends pre-encoded shared WLP1 binary frames (`F_PAGE` / `F_DELETE` / `F_COMMIT`)
   * directly over the WebSocket (`ws.send(bytes)`) without JSON decode/re-encode.
   * Returns `false` if this socket did not negotiate `replicaPackedPages: 1`, is closed, or has no binary sink.
   */
  deliverWlp1(bytes: Uint8Array, seq: number): boolean {
    if (this.closed || this.record.negotiated.packedPages !== true || !this.sink.sendBinary) return false;
    if (bytes.byteLength >= LIMITS.maxOutboundBytes) {
      console.error(`session: refusing to send a ${bytes.byteLength}-byte binary frame over the platform's outbound limit`);
      this.close({ code: 1011, reason: "frame exceeds the outbound limit" });
      return false;
    }
    if (this.delivery?.batcher.hasOpen) this.delivery.batcher.flush();
    this.lastOutboundAt = this.now();
    this.sink.sendBinary(bytes);
    this.sinkSequence++;
    if (seq > this.record.sentRevision) this.record.sentRevision = seq;
    if (seq > (this.record.watermark ?? 0)) this.record.watermark = seq;
    this.record.livenessAt = this.lastOutboundAt;
    return true;
  }

  /** DOD #3: sends a binary WLP1 frame on the ordered replica delivery channel (`["b", idx]`). */
  private sendBinary(bytes: Uint8Array): boolean {
    if (this.closed || !this.sink.sendBinary) return false;
    if (bytes.byteLength >= LIMITS.maxOutboundBytes) {
      console.error(`session: refusing to send a ${bytes.byteLength}-byte binary frame over the platform's outbound limit`);
      this.close({ code: 1011, reason: "frame exceeds the outbound limit" });
      return false;
    }
    if (this.delivery?.batcher.hasOpen) this.delivery.batcher.flush();
    this.lastOutboundAt = this.now();
    this.sink.sendBinary(bytes);
    this.sinkSequence++;
    this.record.livenessAt = this.lastOutboundAt;
    return true;
  }

  /**
   * G0-6 liveness: a tenant socket with no outbound frame for 20 s gets a
   * watermark at the revision it already has, so the edge's TCP stack can
   * notice a dead peer. It certifies nothing new. Batch-frame sockets get it
   * in the `replica.batch` envelope they receive every watermark in (A.0).
   */
  liveness(now: number): Promise<void> {
    return this.serialQuiet(() => {
      const tenant = this.record.tenant;
      if (this.closed || !tenant || tenant.anonymous || now - this.lastOutboundAt < LIMITS.livenessMs) return;
      const revision = this.record.sentRevision;
      this.send(this.record.negotiated.batchFrames
        ? JSON.stringify({ type: "replica.batch", tenant: tenant.route.tenantId, class: deliveryClass(tenant), from: revision, items: [], watermark: revision })
        : frames.replicaWatermark(revision));
      this.record.livenessAt = now;
      this.hooks.persist?.();
    }, "liveness");
  }

  /** One ordered presence delivery from the tenant object (K14), in the socket's order. */
  presenceDelivery(delivery: PresenceDelivery): Promise<void> {
    return this.serialQuiet(() => {
      if (this.closed) return;
      for (const s of delivery.snapshots ?? []) if (s.connectionId === this.record.connectionId) this.presence.snapshot(s.id, s.frame);
      if (delivery.resync) this.presence.resync(id => resyncFrame(id, delivery.resync!));
      else if (delivery.patch !== undefined) this.presence.patch(delivery.patch);
    }, "presenceDelivery");
  }

  /** Next time this session needs the host's alarm. */
  nextWake(): number | null {
    if (this.closed) return null;
    const times = [this.record.pendingUntil, this.record.revalidateAt, this.admissionDueAt()];
    // X07 BUG-5: the stall check also rides the host alarm (the in-memory timer is the fast path).
    if (this.queueActiveSince !== null) times.push(this.queueActiveSince + LIMITS.stallMs);
    if (this.record.tenant && !this.record.tenant.anonymous) times.push(this.lastOutboundAt + LIMITS.livenessMs);
    const due = times.filter((t): t is number => t !== null);
    return due.length ? Math.min(...due) : null;
  }

  // ---- outbound ------------------------------------------------------------------

  /** Sends a frame after any open `replica.batch` (A.4 row 1: a batch is flushed before any other frame). */
  private send(text: string, completion?: InitialCompletion): void {
    if (this.closed) return;
    if (completion && !this.currentInitial(completion.request)) return;
    if (this.delivery?.batcher.hasOpen) this.delivery.batcher.flush();
    const accepted = this.sendRaw(text);
    if (accepted) this.trackQueryReply(text, completion);
  }

  private initialBytes(ref: InitialRequestRef, request?: unknown): number {
    return 1024 + (ref.id.length + ref.path.length + ref.kind.length) * 8 + (request ? JSON.stringify(request).length * 8 : 0);
  }

  private beginInitial(kind: InitialRequestRef["kind"], id: string, path: string, request?: unknown): InitialRequestRef | undefined {
    const generation = (this.record.initialSequence ?? 0) + 1;
    if (!Number.isSafeInteger(generation)) {
      this.send(kind==="query"?frames.queryError(id,path,"initial request generation exhausted; reconnect"):frames.replicaError(id,path,"initial request generation exhausted; reconnect"));
      return undefined;
    }
    const ref: InitialRequestRef = { kind, id, path, epoch: this.record.subscriptionEpoch ?? 0, generation };
    if (!this.initialAdmission.reserve(generation, this.initialBytes(ref, request))) {
      this.send(kind === "query" ? frames.queryError(id, path, "too many pending subscription requests")
        : frames.replicaError(id, path, "too many pending subscription requests"));
      return undefined;
    }
    this.record.initialSequence = generation;
    (this.record.initialRequests ??= Object.create(null))[String(generation)] = ref;
    this.hooks.recoveryChanged?.();
    return ref;
  }

  private forgetInitials(kind: InitialRequestRef["kind"], id: string, keep?: number): void {
    for (const [key, ref] of Object.entries(this.record.initialRequests ?? {})) {
      if (ref.kind === kind && ref.id === id && ref.generation !== keep) { delete this.record.initialRequests![key]; this.initialAdmission.release(ref.generation); }
    }
    this.hooks.recoveryChanged?.();
  }

  private currentInitial(ref: InitialRequestRef): boolean {
    const current = this.record.initialRequests?.[String(ref.generation)];
    return validInitialRef(ref) && ref.epoch === (this.record.subscriptionEpoch ?? 0) && !!current
      && current.epoch === ref.epoch && current.kind === ref.kind && current.id === ref.id && current.path === ref.path;
  }

  /** Only the actual initial operation can accept/reject its semantic request.
   * Feed changes and progress are never a replacement's completion authority. */
  private trackQueryReply(text: string, completion?: InitialCompletion): void {
    const initial = completion?.request;
    if (!/^\{"type":"(?:query|replica)\./.test(text)) return;
    const header = /^\{"type":"((?:query|replica)\.[^"]+)","id":("(?:[^"\\]|\\.)*")/.exec(text);
    if (!header) return;
    const type = header[1]!, id = JSON.parse(header[2]!) as string;
    const success = type === "query.result" || (type === "query.progress" && completion?.outcome === "accepted");
    const window = /"windowRevision":"([a-f0-9]+)"}$/.exec(text.slice(-100))?.[1];
    if (initial && this.currentInitial(initial) && initial.id === id) {
      const terminal = !!completion && initialCompletion(initial, ["f", text], 0)?.outcome === completion.outcome;
      if (terminal) {
        if (initial.kind === "query") {
          const queue = this.record.pendingLiveQueries?.[id];
          const at = queue?.findIndex(request => request.initialGeneration === initial.generation) ?? -1;
          if (at >= 0) {
            const pending = queue!.splice(at, 1)[0]!;
            if (success) {
              const { initialGeneration: _generation, ...request } = pending;
              (this.record.liveQueries ??= Object.create(null))[id] = request;
            }
            if (!queue!.length) delete this.record.pendingLiveQueries![id];
          }
        }
        delete this.record.initialRequests![String(initial.generation)];
        this.initialAdmission.release(initial.generation);
        this.hooks.recoveryChanged?.(); this.hooks.persist?.();
        const collector=this.recoveryInitialFacts,offered=collector?.offered.get(initial.generation);
        if(offered&&sameInitialRef(offered,initial)&&!this.closed&&initial.epoch===(this.record.subscriptionEpoch??0)) {
          collector!.facts.set(initial.generation,{generation:initial.generation,status:"enqueued"});
        }
      }
    }
    const request = this.record.liveQueries?.[id];
    if (request && window && success) request.windowRevision = window;
  }

  private sendRaw(text: string): boolean {
    if (this.closed) return false;
    // 0018: the platform drops outbound frames this large without an error.
    if (exceedsUtf8(text, LIMITS.maxOutboundBytes - 1)) {
      console.error(`session: refusing to send a ${text.length}-character frame over the platform's outbound limit`);
      this.close({ code: 1011, reason: "frame exceeds the outbound limit" });
      return false;
    }
    this.lastOutboundAt = this.now();
    this.sink.send(text);
    this.sinkSequence++;
    return true;
  }

  close(frame: CloseFrame): void {
    // A closed socket settles every Action waiter, even one whose dispatch was abandoned by a stall
    // and never resumes (review r4608249098): a waiting `actionFinished()` then answers "obsolete".
    for (const waiter of this.actionWaiters.values()) { waiter.resolve(null); waiter.done(); }
    if (this.closed) return;
    // BUG-9: every server-initiated close is attributable. Close codes and reasons are fixed protocol strings.
    console.log("session: server close", { code: frame.code, reason: frame.reason, socket: this.record.tenant ? "tenant" : "control" });
    if (this.delivery.batcher.hasOpen) this.delivery.batcher.flush();
    this.resetSubscriptions(this.record.tenant, true);
    this.closed = true;
    this.reportConnection(true);
    const previous = this.record.tenant;
    this.sink.close(frame);
    if (previous) this.hooks.tenantChanged?.(previous, null);
    this.hooks.waitUntil?.(this.presence.closed(previous));
  }

  /** The peer closed or the socket failed. Resolves once presence and terminal release have been told (K14, 0065/0069). */
  closedByPeer(): Promise<void> {
    // A closed socket settles every Action waiter, even one whose dispatch was abandoned by a stall
    // and never resumes (review r4608249098): a waiting `actionFinished()` then answers "obsolete".
    for (const waiter of this.actionWaiters.values()) { waiter.resolve(null); waiter.done(); }
    if (this.closed) return Promise.resolve();
    const release = this.resetSubscriptions(this.record.tenant, true);
    this.closed = true;
    this.reportConnection(true);
    if (this.record.tenant) this.hooks.tenantChanged?.(this.record.tenant, null);
    return Promise.all([this.presence.closed(this.record.tenant), release]).then(() => {});
  }
}

type AuthResponse = { ok: true; id: string; result: Record<string, unknown> } | { ok: false; id: string; error: string; code: string };

function nonBlank(value: string | undefined): string | undefined {
  const trimmed = value?.trim();
  return trimmed ? trimmed : undefined;
}

/** `control_auth_tenant` (lib.rs:4422). */
export function controlAuthTenant(controlOnly: boolean, capabilities: ClientCapabilities | undefined, tenant: string | undefined): string | undefined {
  if (!controlOnly) return tenant;
  if (capabilities?.tenantControl !== 1) return undefined;
  return tenant !== undefined && tenant.trim() !== "" ? tenant : undefined;
}

/** `preserve_subscription_scope` (lib.rs:5223). */
export function preserveScope(old: Connection, next: Connection, capabilities: ClientCapabilities | undefined): boolean {
  if (capabilities?.preserveSubscriptions !== 1) return false;
  const a = old.tenant, b = next.tenant;
  if (!a || !b || a.anonymous) return false;
  return old.projectId === next.projectId
    && same(old.identity, next.identity)
    && old.impersonationId === next.impersonationId
    && same(a.identity, b.identity)
    && sameRoute(a, b)
    && same(a.member, b.member)
    && same(a.delegation, b.delegation)
    && same(a.developerSession, b.developerSession);
}

function sameRoute(a: TenantSession | null, b: TenantSession | null): boolean {
  if (!a || !b) return a === b;
  return a.route.projectId === b.route.projectId && a.route.tenantId === b.route.tenantId && a.route.databaseUrl === b.route.databaseUrl;
}

/** Structural equality (Rust's `PartialEq` on the session structs). */
function same(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) return false;
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  const ka = Object.keys(a), kb = Object.keys(b);
  if (ka.length !== kb.length) return false;
  return ka.every(k => same((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k]));
}

function anonymousSession(route: { projectId: string; tenantId: string; databaseUrl: string }): TenantSession {
  return {
    identity: { projectId: route.projectId, account: { id: "", email: "", emailVerified: false, name: "", avatarUrl: "", provider: "" } },
    route,
    member: { id: "", accountId: "", status: "", displayName: "", avatarUrl: "", role: "", permissions: null, membershipRevision: 0 },
    admissionRevision: 0,
    delegation: null,
    developerSession: null,
    anonymous: true,
  };
}

/** `auth.result.result.localIdentity` (lib.rs:4618-4636, 4741-4761). */
function localIdentity(session: TenantSession, developer: boolean) {
  const a = session.identity.account, m = session.member;
  const account = { id: a.id, email: a.email, name: a.name, avatarUrl: a.avatarUrl };
  return {
    auth: developer ? { account, developerSession: session.developerSession } : { account },
    tenant: { id: session.route.tenantId },
    member: { id: m.id, accountId: m.accountId, status: m.status, role: m.role, displayName: m.displayName, permissions: m.permissions },
  };
}

/**
 * The socket's delivery class: sockets of one tenant with the same permissions
 * receive the same encoded frames (design rule: encode once per class). K09
 * refines classes from visibility plans; the wire `class` is informational
 * (A.4 row 1), 16 lowercase hex.
 */
export function deliveryClass(tenant: TenantSession): string {
  let h = 0xcbf29ce484222325n;
  for (const ch of `${tenant.route.tenantId}\u0000${JSON.stringify(tenant.member.permissions)}`) {
    h ^= BigInt(ch.codePointAt(0)!);
    h = (h * 0x100000001b3n) & 0xffffffffffffffffn;
  }
  return h.toString(16).padStart(16, "0");
}

function withDeadline<T>(promise: Promise<T>, ms: number): Promise<T> {
  if (ms <= 0) return Promise.reject(new AuthTimeout());
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([
    promise,
    new Promise<T>((_, reject) => { timer = setTimeout(() => reject(new AuthTimeout()), ms); }),
  ]).finally(() => { if (timer !== undefined) clearTimeout(timer); });
}
