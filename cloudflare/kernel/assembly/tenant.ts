/// <reference path="../host/src/shims.d.ts" />
import type { TenantCall } from "../host/src/invoke";
import type { ModuleExportsSource } from "../host/src/index";
import { validateValue } from "../host/src/index";
import { ReplicaTenantObject } from "../delivery/object";
import { R2PlanStore, type PlanStore } from "../migrate/plan";
import { QueryEngine, moduleFromManifest, snapshotRunner, kernelVisibility, type Manifest, type LiveQueries, type QueryModule } from "../query/index";
import { MODULE_KEY, storedManifest, type StoredModule } from "../reducer/tenant";
import { RECEIPT_PRUNE_KEY } from "../reducer/tenant";
import { RECEIPT_PRUNE_INTERVAL_MS } from "../reducer/receipts";
import type { AdmitOptions } from "../reducer/object";
import { pruneChangeLog, PRUNE_INTERVAL_MS } from "../capture/index";
import type { CommittedCall } from "../reducer/path";
import { RECEIPT_QUERY } from "../reducer/receipts";
import { identityOf, invocationInfoOf } from "../reducer/path";
import type { ClientFrame } from "../session/decode";
import type { SocketView, TenantSession } from "../session/ports";
import { rpc, type GatewayRpc } from "../session/rpc";
import { TenantPresence } from "../presence/tenant";
import { presenceConfig, type ConnectionReport } from "../presence/hub";
import { type FilesRemapResult, TenantFiles } from "../files/tenant-files";
import type { PortResult } from "../../control/operator/tenant/port";
import { filesRpc, type FilesTenantRpc } from "../files/rpc";
import { filesConfigFromEnv } from "../files/config";
import { reducerFiles } from "../files/reducer";
import { TenantOperator } from "../../control/operator/tenant/operator";
import { TENANT_DELETED_REASON, TENANT_RELEASE_PENDING, type OperatorDataSink, type RowsQuery, type ServedModule } from "../../control/operator/tenant/port";
import { TenantMemberships } from "./memberships";
import type { AssemblyGatewayEnv } from "./gateway";
import type { BakedRelease } from "./releases";
// @ts-expect-error K19 build alias; the bundle ships in this Worker version.
import * as generated from "gonvex:releases";

import { Scheduler, TenantAlarm, storageAlarm, storageDueWhen, parseCronSpecs, type ActiveModule, type DurableRun } from "../scheduler/index";
import { ActionCalls, type CallJob, type CallFinished } from "../../actions/src/calls";
import { WorkflowDispatcher } from "../../actions/src/tenant";
import { WorkflowHandoff, type HandoffJob } from "../../actions/src/handoff";
import type { TenantActionPort, TenantCallRequest, ClaimRequest, RenewRequest, CompleteRequest, ScheduleRequest } from "../../actions/src/ports";
import type { ActionSession } from "../../actions/src/session";
import { identityOf as actionIdentity, isAnonymous, systemSession } from "../../actions/src/session";
import type { DirectCall } from "../../actions/src/worker";
import type { ActionReport } from "../../actions/src/runtime";
import { directProvenance, publicInfo, persisted } from "../../actions/src/provenance";
import { actionSession } from "./action-session";
import { frames, echoTrace } from "../session/protocol";
import type { MessageTrace } from "../session/decode";
import { serviceSession, type ServiceGrant } from "../principals/grant";
import type { ServiceTenantCall, ServiceTenantOutcome } from "../principals/frames";
import { executeQuery } from "../query/call";
import { replicaModule } from "../delivery/definition";
import { collectionQuery } from "./replica-query";
import { flushReferences } from "../reducer/reference/integrity";
import { overrunMarkerKey } from "./deadline";
import { writeAdmissionError } from "../reducer/admission";
import { DeliveryAdmissionError, MemberAccessChangedError } from "../delivery/authority";
import { staleScopeError } from "../delivery/protocol";
import { retryable } from "../reducer/errors";


import { IMPORT_KEY, transferAllowed, transferIntoTenant, type TransferEnv } from "./tenant-transfer";
import { discardRestore, finishRestore, restoreStep, snapshotObject } from "./snapshot";
import { fixtureSpans, setSpanTiming, span, spanTimingFromEnv, spanTimingOn } from "../delivery/spans";
import { filesBucket, filesBucketByName, idJurisdiction, isMultiRegionEnv, objectNamespace, stackJurisdiction, type FilesBucketEnv, type StackJurisdiction } from "./residency";
import { CheckpointCompactor, type CheckpointTableSpec } from "../checkpoint/index";
import {
  TxLogController,
  defaultTxTableId,
  ensureTxLogSchema,
  listLegacySyncTriggers,
  readTxSeq,
  type FanoutTableSpec,
  type TxChange,
  type TxLogCommitSummary,
} from "../tx-log/index";
import {
  buildWlp1DeliveryBatches,
  type Wlp1BatchFanoutResult,
  type Wlp1DeliveryReceipt,
  type Wlp1Subscriber,
} from "../delivery/wlp1-delivery";
import {
  CHECKPOINT_ALARM_KEY,
  buildClassCheckpointSpecs,
  checkpointIntervalMs,
  checkpointMinSeqDelta,
  computeMemberCheckpointVisibilityClass,
  discoverCheckpointTables,
  type CheckpointVisibilityAssignment,
  type CheckpointsEnv,
  type TenantCheckpointStatus,
  type TenantCompactOptions,
  type TenantCompactReport,
} from "./checkpoints";
import {
  buildLiveTableCatalog,
  prepareLiveWlp1Fanout,
  type LiveTableCatalog,
} from "./wlp1-live";
import type {
  TxLogModeRequest,
  TxLogModeResult,
  TxLogStatus,
  TxLogVerifyRequest,
  TxLogVerifyResult,
} from "./tx-log-admin";

// Match projectModuleFromManifest: an omitted/null artifact format becomes 0.
const artifactFormat = (generation: unknown): number => typeof generation === "number" ? generation : 0;
const releases = (generated as { releases: Record<string, BakedRelease> }).releases;
/**
 * X14: the exact baked release a stored module was written from. A wake whose stored module carries this marker
 * already holds `storedManifest(release.manifest)` and needs neither a rewrite nor a second activation: on dev each
 * cold wake rewrote the whole manifest twice and parsed it twice before the first RPC (e.g. Control's `admit`
 * during sign-in) could run.
 */
export function releaseSource(release: BakedRelease): string {
  return JSON.stringify([(generated as { version?: string }).version ?? "", release.project, release.hash, release.generation]);
}
const PROJECT_KEY = "assembly/project";
/** The grace end presence last armed, kept across a memory loss (K14). */
const PRESENCE_ALARM_KEY = "assembly/presence-alarm";
/** The tenant plan Control built with this release (builder `module.release.planId`). */
const bakedPlanId = (release: BakedRelease): string | undefined =>
  ((release.manifest.module as Record<string, unknown> | undefined)?.release as { planId?: string } | undefined)?.planId;
export interface AssemblyTenantEnv extends AssemblyGatewayEnv, TransferEnv, FilesBucketEnv {
  RELEASES: R2Bucket;
  FILES: R2Bucket;
  /** Optional R2 bucket for Phase 3 immutable WLP1 base checkpoints. */
  CHECKPOINTS?: R2Bucket;
  /** Opt-in flag ("1") enabling periodic R2 checkpoint compaction alarms. */
  GONVEX_CHECKPOINTS_ENABLED?: string;
  GONVEX_CHECKPOINTS_INTERVAL_MS?: string;
  GONVEX_CHECKPOINTS_MIN_SEQ_DELTA?: string;
  ACTIONS: { call(input: DirectCall): Promise<ActionReport | { pending: true; id: string }> };
  ACTION_WORKFLOW: Workflow<CallJob | HandoffJob>;
  /** X13g (0094 B): the per-tenant ActionHost in the Actions Worker script; absent on an older topology. */
  ACTION_HOST?: DurableObjectNamespace;
  [key: string]: unknown;
}

interface ActionHostStub {
  call(input: DirectCall): Promise<ActionReport | { pending: true; id: string }>;
  hold(request: { v: 1; projectId: string; tenantId: string; region?: string | null; locationHint?: string | null; generation: number }): Promise<unknown>;
  release(request: { v: 1; generation: number }): Promise<unknown>;
}

/** X13c: one log line per Reducer that waited or ran long (path only; never arguments), to split its wall time. */
export function slowCallLog(kind: string, path: string, queued: number, started: number, now = Date.now()): void {
  const waitMs = started - queued, totalMs = now - queued;
  if (totalMs >= SLOW_CALL_MS) console.log("reducer: slow call", { kind, path, waitMs, runMs: now - started, totalMs });
  else span("tenant.reducer", { kind, path, waitMs, runMs: now - started, totalMs });
}
const SLOW_CALL_MS = 100;

export class AssemblyTenant extends ReplicaTenantObject<AssemblyTenantEnv> {
  readonly queries: QueryEngine;
  private scheduler: Scheduler | undefined;
  private calls: ActionCalls | undefined;
  private alarms: TenantAlarm | undefined;
  readonly files: TenantFiles;
  private readonly selfRegion: StackJurisdiction | null;
  private readonly filePort: FilesTenantRpc;
  private readonly presence: TenantPresence;
  private readonly operator: TenantOperator;
  private readonly memberships: TenantMemberships;
  private readonly openedAt = Date.now();
  private membershipRetry: number | null = null;
  private receiptRetry: number | null = null;
  private logRetry: number | null = null;
  private checkpointCompactor: CheckpointCompactor | undefined;
  private checkpointNextRunAt: number | null = null;
  private readonly txLogController: TxLogController;
  private liveTableCatalog: { readonly generation: number; readonly artifactHash: string; readonly catalog: LiveTableCatalog } | undefined;
  private readonly wlp1HostQueues = new Map<string, Promise<unknown>>();
  private wlp1LastDispatch: Promise<void> = Promise.resolve();
  private lastLiveWlp1Stats: Wlp1BatchFanoutResult["stats"] | null = null;
  private queryModule: { hash: string; module: QueryModule } | undefined;
  private fixtureRecoveryFailure=false;

  /**
   * X15: lazy. Reading `exports` evaluates the release's app bundle (several MB) in this isolate; a cold wake
   * that only answers Control's `admit` (each sign-in re-admits the account on all its tenants) skips it.
   * The engine evaluates it on the first call that runs module code.
   */
  protected bundle(hash: string): ModuleExportsSource | undefined {
    const release = Object.values(releases).find((candidate) => candidate.hash === hash);
    return release ? () => release.exports : undefined;
  }
  protected plans(): PlanStore { return new R2PlanStore(this.env.RELEASES); }
  protected override liveQueries(): LiveQueries | undefined { return this.queries?.live; }
  protected override operatorSink(): OperatorDataSink { return rpc(this.env.CONTROL, "control"); }
  protected override wlp1DeliveryActive(): boolean {
    return this.txLogController.getMode() !== "triggers" || this.env.GONVEX_PACKED_PAGES === "1";
  }
  protected override composition() {
    return {
      tenantOnly: true,
      beforeInvoke: async (call: TenantCall) => {
        if (call.kind !== "reducer") return;
        this.ctx.storage.kv.put(overrunMarkerKey(this.kernel.module?.artifactHash, call.invocation.commandId, call.function), { commandId: call.invocation.commandId, path: call.function, artifact: this.kernel.module?.artifactHash,
          revision: this.ctx.storage.sql.exec<{ revision: number }>("SELECT revision FROM _gonvex_sync_clock WHERE singleton=1").toArray()[0]?.revision ?? 0 });
        // The causal marker must survive the platform resetting a pure loop.
        // This happens before the application storage transaction opens.
        await this.ctx.storage.sync();
      },
      afterInvoke: (call: TenantCall) => { if (call.kind === "reducer") this.ctx.storage.kv.delete(overrunMarkerKey(this.kernel.module?.artifactHash, call.invocation.commandId, call.function)); },
      files: () => reducerFiles({
        bucket: filesBucket(this.env, this.selfRegion),
        bucketFor: (name) => filesBucketByName(this.env, name, this.selfRegion),
        configured: this.files.configured,
      }),
      restoreManifest: (stored: StoredModule): StoredModule => {
        // Maintenance must not adopt the capture before Control can freeze and
        // validate it. The constructor has verified this exact retained pin.
        if (this.env.GONVEX_TOPOLOGY_TRANSITION === "1") return stored;
        const release = releases[stored.projectId];
        if (!release) return stored;
        const source = releaseSource(release);
        // Same release as stored: keep it (no rewrite). Otherwise store the form `activate` stores, marked.
        return stored.source === source ? stored : { projectId: stored.projectId, manifest: storedManifest(release.manifest), source };
      },
    };
  }

  constructor(ctx: DurableObjectState, env: AssemblyTenantEnv) {
    const constructedAt = Date.now();
    if (spanTimingFromEnv(env)) setSpanTiming(true);
    if (env.GONVEX_TOPOLOGY_TRANSITION === "1") {
      // The legacy Control freeze API itself needs a framework bridge deploy.
      // Refuse stale captures BEFORE KernelTenant.restore can install code or
      // replace MODULE_KEY. New/uninstalled tenants also wait for maintenance.
      const stored = ctx.storage.kv.get<StoredModule>(MODULE_KEY);
      const release = stored && releases[stored.projectId];
      const module = stored?.manifest.module as { hash?: unknown; generation?: unknown } | undefined;
      // Control's publication counter is not the artifact format generation.
      // The retained artifact must match the captured artifact; Control checks
      // the separate publication tuple when it freezes the complete catalog.
      const captured = release?.manifest.module as { hash?: unknown; generation?: unknown } | undefined;
      if (!stored || !release || release.project !== stored.projectId || release.hash !== module?.hash
        || captured?.hash !== module?.hash || artifactFormat(captured?.generation) !== artifactFormat(module?.generation))
        throw new Error("topology bridge does not contain the retained active Tenant release");
    }
    super(ctx, env);
    const restoreMs = Date.now() - constructedAt; // KernelTenant.restore runs synchronously inside super()
    this.queries = new QueryEngine({
      module: () => this.activeQueryModule(),
      visibility: kernelVisibility(this.delivery.registry),
      run: (body) => this.kernel.reducers.serial(() => snapshotRunner(this.kernel.storage)(body)),
      replica: (session, _path, fn, args) => this.kernel.reducers.serial(() => {
        const stored = this.ctx.storage.kv.get<StoredModule>(MODULE_KEY)!;
        return collectionQuery(this.kernel.storage, this.delivery.registry, replicaModule(stored.projectId, stored.manifest), session, fn, args);
      }),
      validateArgs: (schema, args) => { try { validateValue(schema, args); return null; } catch (error) { return (error as Error).message; } },
      handler: async (session, path, args) => {
        const report = await this.kernel.reducers.serial(() => this.kernel.invoke({ function: path, kind: "query", args, identity: identityOf(session), invocation: invocationInfoOf(session, crypto.randomUUID(), this.kernel.module!.artifactHash), anonymous: session.anonymous }));
        return report.ok ? { ok: true, text: report.value ?? "null" } : { ok: false, error: report.error?.message ?? "query failed" };
      },
    });
    this.selfRegion = (idJurisdiction(ctx.id) as StackJurisdiction | null | undefined)
      ?? (!isMultiRegionEnv(env) ? stackJurisdiction(env) : null);
    this.files = new TenantFiles({
      sql: ctx.storage.sql,
      transactionSync: (f) => ctx.storage.transactionSync(f),
      bucket: filesBucket(env, this.selfRegion),
      bucketFor: (name) => filesBucketByName(env, name, this.selfRegion),
      config: filesConfigFromEnv(env, this.selfRegion),
    });
    if (!transferAllowed(env, ctx.id.name ?? "") || ctx.storage.kv.get<{phase:string}>(IMPORT_KEY)?.phase === "ready") this.files.ensureSchema();
    this.filePort = filesRpc(this.files);
    this.presence = new TenantPresence({
      tenantId: ctx.id.name ?? "", config: presenceConfig(env), gateway: (name) => rpc<GatewayRpc>(env.GATEWAY, name),
      registeredGateways: () => this.registeredGateways(), waitUntil: (p) => ctx.waitUntil(p),
      armAlarm: (at) => { ctx.storage.kv.put(PRESENCE_ALARM_KEY, at); ctx.waitUntil(this.armEarlier(at)); },
      lostPending: async () => ctx.storage.kv.get<number>(PRESENCE_ALARM_KEY) !== undefined,
    });
    this.operator = new TenantOperator({ storage: ctx.storage, tenantStorage: this.kernel.storage, capture: this.kernel.capture.state, wake: this.kernel.capture.wake, migrator: this.kernel.migrator });
    this.memberships = new TenantMemberships(this.kernel, ctx.storage);
    this.txLogController = new TxLogController(ctx.storage.sql, ctx.storage.kv);
    this.kernel.storage.txLogMode = () => {
      const mode = this.txLogController.getMode();
      if (mode !== "triggers") return mode;
      return this.env.GONVEX_PACKED_PAGES === "1" && this.delivery.hasPackedSubscribers() ? "dual" : "triggers";
    };
    this.kernel.storage.txLogTableId = defaultTxTableId;
    this.kernel.capture.wake.subscribe(() => {
      // Clear any backoff delay so pending outbox rows are picked up immediately without arming an alarm when empty.
      this.membershipRetry = null;
      this.notifyScheduled();
    });
    ctx.blockConcurrencyWhile(async () => {
      const project = ctx.storage.kv.get<string>(PROJECT_KEY);
      const release = project && releases[project];
      if (release) {
        if (env.GONVEX_TOPOLOGY_TRANSITION !== "1") {
          const stored = ctx.storage.kv.get<StoredModule>(MODULE_KEY);
          const active = this.kernel.module;
          const wakeAt = Date.now();
          // `restore()` installed and stored exactly this release: activation would install the same code and
          // write the same value. Only its receipt-expiry alarm is still owed to a fresh object.
          const current = !!active && active.projectId === project && stored?.projectId === project && stored.source === releaseSource(release);
          if (current) await this.armReceiptExpiry();
          else await super.activate(project, release.manifest, null);
          // X14: cold-wake cost before the first RPC runs (opt-in dev spans only).
          span("tenant.wake", { restoreMs, activated: !current, activateMs: Date.now() - wakeAt });
        }
        await this.setupScheduled();
      }
    });
  }

  private scheduledNotifyQueued = false;
  private notifyScheduled(): void {
    if (this.scheduledNotifyQueued) return;
    this.scheduledNotifyQueued = true;
    this.ctx.waitUntil(
      Promise.resolve()
        .then(() => {
          this.scheduledNotifyQueued = false;
          return this.setupScheduled();
        })
        .then(() => this.scheduler?.notify()),
    );
  }

  private syncInfrastructureInstalled(): boolean {
    return this.ctx.storage.sql.exec("SELECT 1 FROM sqlite_master WHERE type='table' AND name='_gonvex_action_outbox'").toArray().length > 0;
  }
  private async armEarlier(at: number): Promise<void> {
    const existing = await this.ctx.storage.getAlarm();
    const set = existing === null || at < existing;
    if (set) await this.ctx.storage.setAlarm(at);
    // 505 presence diagnostics: times only (opt-in via span timing).
    if (spanTimingOn()) console.log(JSON.stringify({ diag: "presence", event: "armEarlier", tenant: this.ctx.id.name ?? "", now: Date.now(), at, existing, set }));
  }
  private activeQueryModule(): QueryModule | null {
    const active = this.kernel.module;
    if (!active) return null;
    if (this.queryModule?.hash !== active.artifactHash) {
      const stored = this.ctx.storage.kv.get<StoredModule>(MODULE_KEY)!;
      this.queryModule = { hash: active.artifactHash, module: moduleFromManifest(stored.projectId, stored.manifest as Manifest, active.artifactHash) };
    }
    return this.queryModule.module;
  }
  override async dispatch(socket: SocketView, frame: ClientFrame): Promise<string[]> {
    if (!spanTimingOn() || (frame.type !== "reducer.call" && frame.type !== "reducer.callMany")) return this.dispatchFrame(socket, frame);
    // X13i (dev spans only): the tenant's whole dispatch, then how long its writes took to become durable
    // after the reply was returned (the platform holds the reply and deliveries until then: the output gate).
    const arrived = Date.now();
    const out = await this.dispatchFrame(socket, frame);
    const returned = Date.now();
    this.ctx.waitUntil(this.ctx.storage.sync().then(() => span("tenant.dispatch", { type: frame.type, dispatchMs: returned - arrived, durableAfterMs: Date.now() - returned }), () => undefined));
    return out;
  }
  private async dispatchFrame(socket: SocketView, frame: ClientFrame): Promise<string[]> {
    // Every real caller supplies its current server-owned scope, including a
    // writer with no subscriptions. Its no-op commit watermark is scoped too.
    try {
      if (socket.tenant && !socket.tenant.anonymous && !this.delivery.observe(socket, false)) throw staleScopeError();
    } catch (error) {
      // X17m: a stale admission refused at attach is answered like an admission refusal (the hand-off sent auth.error).
      // The frame's error returns on this RPC reply and auth.error on the commit channel, so the client may see the
      // error first; reducers get `transient` (retried), replica/query errors reach that path until it re-authenticates
      // and resubscribes, as for DeliveryAdmissionError (#543 review, accepted).
      if (!(error instanceof DeliveryAdmissionError || error instanceof MemberAccessChangedError) || (socket as SocketView & {queryRecovery?:boolean}).queryRecovery) throw error;
      const refused = (id:string,path:string,trace?:MessageTrace) => frame.type.startsWith("reducer.") ? frames.reducerError(id,path,error.message,"transient",trace)
        : frame.type.startsWith("query.") ? frames.queryError(id,path,error.message) : frame.type.startsWith("action.") ? frames.actionError(id,path,error.message,trace) : frames.replicaError(id,path,error.message);
      if (frame.type === "reducer.call" || frame.type === "query.call" || frame.type === "query.subscribe" || frame.type === "action.call" || frame.type === "replica.open") return [refused(frame.id,frame.path,"trace" in frame?frame.trace:undefined)];
      if (frame.type === "reducer.callMany") return frame.calls.map(call=>refused(call.id,call.path,call.trace));
      if (frame.type === "replica.openMany" || frame.type === "replica.bootstrap") return frame.opens.map(open=>refused(open.id,open.path));
      throw error;
    }
    if (!(socket as SocketView & { queryRecovery?: boolean }).queryRecovery && !["query.subscribe", "replica.open", "replica.openMany", "replica.bootstrap", "replica.close"].includes(frame.type)) this.delivery.externalEvent(socket.host);
    if(this.env.GONVEX_ASSEMBLY_FIXTURE_KEY&&this.fixtureRecoveryFailure&&(socket as SocketView & {queryRecovery?:boolean}).queryRecovery
      &&frame.type==="replica.openMany"&&!frame.opens.length){
      this.fixtureRecoveryFailure=false;throw new Error("assembly fixture: scope registration fault");
    }
    if (frame.type === "query.call" && frame.path === RECEIPT_QUERY) return super.dispatch(socket, frame);
    if (frame.type === "query.unsubscribe") {
      this.delivery.queryUnsubscribe(socket, frame.id);
      return [];
    }
    if (frame.type === "query.subscribe") return this.delivery.querySubscribe({ ...socket, queryId: frame.id } as SocketView, (db) => {
      // Install and enqueue the initial result before a later reducer can commit.
      // Recovery uses this identical auth/visibility path inside the holder barrier.
      if ((socket as SocketView & { queryRecovery?: boolean }).queryRecovery === true && socket.tenant) {
        const session = socket.tenant;
        const row = db.run("SELECT account_id,status,role,permissions,membership_revision FROM members WHERE id=$1", [session.member.id]).rows[0];
        if (!row || row[0] !== session.identity.account.id || row[1] !== "active" || row[2] !== session.member.role
          || JSON.stringify(JSON.parse(String(row[3]))) !== JSON.stringify(session.member.permissions) || Number(row[4]) !== session.member.membershipRevision) throw new Error("delivery recovery Member authorization changed");
      }
      return this.queries.live.subscribeSnapshot(db, socket.connectionId, socket.tenant, frame);
    }, (socket as SocketView & { queryRecovery?: boolean }).queryRecovery === true);
    const query = await this.queries.dispatch(socket, frame);
    if (query) return query;
    if (frame.type === "presence.set" || frame.type === "presence.subscribe" || frame.type === "presence.unsubscribe") return this.presence.frame(socket, frame);
    if (frame.type === "action.call" && socket.tenant) {
      const session = actionSession(socket.tenant);
      session.reply = { host: socket.host, connectionId: socket.connectionId, epoch: socket.subscriptionEpoch ?? 0, id: frame.id, path: frame.path, ...(socket.actionGeneration === undefined ? {} : { generation: socket.actionGeneration }), ...(frame.trace ? { traceJson: JSON.stringify(echoTrace(frame.trace)) } : {}) };
      const result = await this.socketAction({ session, path: frame.path, args: frame.args });
      if ("pending" in result) return [];
      return [this.actionFrame(frame.id, frame.path, result, frame.trace)];
    }
    return super.dispatch(socket, frame);
  }
  async presenceLeave(id: string, host: string, previous?: ConnectionReport | null): Promise<void> { await this.presence.leave(id, host, previous ?? null); }
  override async connectionReset(id: string, epoch: number): Promise<void> { await super.connectionReset(id, epoch); this.queries.live.clear(id); }
  override async connectionRelease(id: string, epoch: number): Promise<{ v: 1; status: "retired" | "stale" }> {
    const result = await super.connectionRelease(id, epoch);
    if (result.status === "retired") this.queries.live.clear(id);
    return result;
  }
  override async alarm(): Promise<void> {
    await this.setupScheduled();
    if (this.alarms) {
      await this.alarms.fire();
      return;
    }
    if (this.kernel.migrator.wantsAlarm()) await this.kernel.migrator.alarm();
    // 505: without the scheduler (no module or sync schema yet) presence still owns grace ends on this alarm.
    const due = this.presenceDue();
    if (due !== null && due <= Date.now()) await this.presenceAlarm();
    const next = this.presenceDue();
    if (next !== null) await this.armEarlier(next);
    if (this.checkpointsAlarmEnabled()) {
      const intervalMs = checkpointIntervalMs(this.env as CheckpointsEnv);
      const cpDue = this.checkpointDue(intervalMs);
      if (cpDue <= Date.now()) {
        await this.runCheckpointAlarm(Date.now(), intervalMs, checkpointMinSeqDelta(this.env as CheckpointsEnv));
      }
      await this.armEarlier(this.checkpointDue(intervalMs));
    }
  }
  /**
   * When presence needs the alarm: the hub's earliest pending grace end, or after a memory loss the one
   * recorded when it was armed (`assembly/presence-alarm`), so a reset object still publishes it.
   */
  private presenceDue(): number | null {
    return this.presence.nextAlarm() ?? this.ctx.storage.kv.get<number>(PRESENCE_ALARM_KEY) ?? null;
  }
  /**
   * The presence alarm source. The record is cleared only after presence ran, and only when no grace end
   * is pending any more: clearing it first (as before 505) dropped a grace end that the run did not
   * publish, and with it the alarm's cover for that offline.
   */
  private async presenceAlarm(): Promise<void> {
    await this.presence.alarm();
    const next = this.presence.nextAlarm();
    if (next === null) this.ctx.storage.kv.delete(PRESENCE_ALARM_KEY);
    else this.ctx.storage.kv.put(PRESENCE_ALARM_KEY, next);
  }

  /**
   * X13g (0094 B): a socket's `profile: "agent"` Action runs in this tenant's resident ActionHost, whose
   * isolate keeps the evaluated module while the tenant has subscribers (Rust's module host is resident);
   * every other Action keeps the stateless ActionWorker. A host the Actions script does not have yet
   * (deploy skew) is answered by the ActionWorker; an error after the host took the call is not retried.
   */
  private async socketAction(input: DirectCall): Promise<ActionReport | { pending: true; id: string }> {
    const host = this.actionHost();
    if (host && this.kernel.module?.functions.get(input.path)?.raw.actionProfile === "agent") {
      // Review of #509: the fallback is decided by evidence, not by error text. The host must start the
      // run here (`startCall`) with this owner before the Action can execute; if that start never reached
      // this tenant, nothing ran and the ActionWorker answers instead (an Actions script rolled back to a
      // version without ActionHost, a host that failed before its start, deploy skew). If it did, the error
      // stands: the run is ended by the X13b sweep and the Action runs at most once.
      const owner = `inline:${crypto.randomUUID()}`;
      this.hostStarts.set(owner, false);
      try { return await host.call({ ...input, inlineOwner: owner }); }
      catch (error) {
        if (this.hostStarts.get(owner)) throw error;
        console.error("action host: call failed before its run started; the ActionWorker answers", { path: input.path, error: String((error as Error)?.message ?? error).slice(0, 200) });
      } finally { this.hostStarts.delete(owner); }
    }
    return this.env.ACTIONS.call(input);
  }
  /** Owners of host calls in flight, and whether their run reached `startCall` (review of #509). */
  private readonly hostStarts = new Map<string, boolean>();
  /** X13g review: monotonic across this object's restarts (time-based), so a reordered release never drops a newer hold. */
  private hostGeneration = 0;
  private actionHost(): ActionHostStub | undefined {
    const namespace = this.env.ACTION_HOST;
    if (!namespace) return undefined;
    const target = objectNamespace(this.env, namespace, this.selfRegion);
    return (target as unknown as { getByName(name: string): ActionHostStub }).getByName(this.ctx.id.name ?? "");
  }
  /** X13g: hold the ActionHost while this tenant has live subscribers; evaluate its module at the first one. */
  protected override subscribersChanged(holding: boolean): void {
    const host = this.actionHost(), projectId = this.kernel.module?.projectId;
    if (!host || !projectId) return;
    this.hostGeneration = Math.max(Date.now(), this.hostGeneration + 1);
    const generation = this.hostGeneration;
    const work = holding
      ? host.hold({ v: 1, projectId, tenantId: this.ctx.id.name ?? "", ...(this.selfRegion ? { region: this.selfRegion } : {}), generation })
      : host.release({ v: 1, generation });
    this.ctx.waitUntil(Promise.resolve(work).then(() => undefined, (error) => console.error("action host: hold/release failed", { holding, error: String((error as Error)?.message ?? error).slice(0, 200) })));
  }
  /** X13g: the ActionHost's periodic check: still wanted while this tenant holds subscribers. */
  async actionHostWanted(): Promise<boolean> { return this.keepAlive.holding; }
  private actionFrame(id: string, path: string, result: ActionReport, trace?: MessageTrace): string {
    if (!result.ok) return frames.actionError(id, path, result.error, trace);
    return `{"type":"action.result","id":${JSON.stringify(id)},"path":${JSON.stringify(path)},"result":${result.value}`
      + (result.committedRevision === undefined ? "" : `,"committedRevision":${result.committedRevision}`) + (trace ? `,"trace":${JSON.stringify(echoTrace(trace))}` : "") + "}";
  }
  private async setupScheduled(): Promise<void> {
    const module = this.kernel.module;
    if (!module || this.scheduler) return;
    // provision()/operatorApplyRelease() persist the project before the migrations that create the sync
    // infrastructure. After a reset in between, the constructor activates the project again: the scheduler
    // (outbox, migration alarm) waits for that schema, and provisioning resumes through the normal path.
    if (!this.syncInfrastructureInstalled()) return;
    const tenantId = this.ctx.id.name ?? "";
    const stored = () => this.ctx.storage.kv.get<StoredModule>(MODULE_KEY)!;
    const active: ActiveModule = {
      kindOf: (path) => this.kernel.module?.functions.get(path)?.kind as ReturnType<ActiveModule["kindOf"]>,
      artifactHash: () => this.kernel.module!.artifactHash,
      crons: () => parseCronSpecs((stored().manifest.module as Record<string, unknown>).crons),
    };
    this.alarms = new TenantAlarm(storageAlarm(this.ctx.storage));
    this.scheduler = new Scheduler({ storage: this.ctx.storage, project: module.projectId, tenant: tenantId, module: active,
      reducers: { runReducer: (run) => this.runScheduledReducer(run) },
      actions: new WorkflowHandoff(this.env.ACTION_WORKFLOW as Workflow<HandoffJob>, module.projectId, tenantId, { region: this.selfRegion }),
      dueWhen: { evaluate: (sql, now) => this.kernel.reducers.serial(() => storageDueWhen(this.kernel.storage).evaluate(sql, now)) },
    });
    this.scheduler.attach(this.alarms);
    this.calls = new ActionCalls({ storage: this.ctx.storage, projectId: module.projectId, tenantId, region: this.selfRegion,
      dispatcher: new WorkflowDispatcher(this.env.ACTION_WORKFLOW as Workflow<CallJob>),
      wake: () => this.alarms!.arm().then(() => undefined), onFinished: (finished) => this.finished(finished),
    });
    this.alarms.register(this.calls.alarmSource());
    this.alarms.register({ name: "migrations", nextAt: (now) => this.kernel.migrator.wantsAlarm() ? now : null,
      run: async () => { await this.kernel.reducers.serial(() => this.kernel.migrator.alarm()); return 1; } });
    this.alarms.register({ name: "receipts", nextAt: () => this.kernel.module?.offlineMaxAgeMs == null ? null : this.receiptRetry ?? (this.ctx.storage.kv.get<number>(RECEIPT_PRUNE_KEY) ?? this.openedAt) + RECEIPT_PRUNE_INTERVAL_MS,
      run: async (now) => { const result = await this.kernel.pruneReceipts(now, { force: true, maxPages: 20 }); this.receiptRetry = result && !result.done ? now + 1000 : null; return result?.pages ?? 0; } });
    this.alarms.register({ name: "change-log", nextAt: () => this.logRetry ?? (this.ctx.storage.kv.get<number>("assembly/log-pruned") ?? this.openedAt) + PRUNE_INTERVAL_MS,
      run: async (now) => { const result = await this.kernel.reducers.serial(() => pruneChangeLog(this.ctx.storage, { maxPages: 20 })); this.logRetry = result.done ? null : now + 1000; if (result.done) this.ctx.storage.kv.put("assembly/log-pruned", now); return result.pages; } });
    this.alarms.register({ name: "presence", nextAt: () => this.presenceDue(), run: async () => { await this.presenceAlarm(); return 1; } });
    this.alarms.register({ name: "memberships", nextAt: (now) => this.membershipRetry ?? (this.hasMemberships() ? now : null),
      run: async (now) => { const n = await this.projectMemberships(); this.membershipRetry = this.hasMemberships() ? now + 1000 : null; return n; } });
    if (this.checkpointsAlarmEnabled()) {
      const intervalMs = checkpointIntervalMs(this.env as CheckpointsEnv);
      const minSeqDelta = checkpointMinSeqDelta(this.env as CheckpointsEnv);
      this.alarms.register({
        name: "checkpoints",
        nextAt: () => this.checkpointDue(intervalMs),
        run: async (now) => {
          const report = await this.runCheckpointAlarm(now, intervalMs, minSeqDelta);
          return report.skipped ? 0 : report.pagesUploaded;
        },
      });
    }

    await this.scheduler.notify();
  }
  /** X17f: distinguishes the projection pushes' outbox markers within one millisecond. */
  private membershipPushes = 0;
  private hasMemberships(): boolean {
    try { return this.ctx.storage.sql.exec("SELECT 1 FROM _gonvex_control_plane_membership_outbox LIMIT 1").toArray().length > 0; }
    catch { return false; } // A legacy schema may not declare the projection outbox.
  }
  private async projectMemberships(): Promise<number> {
    if (!this.hasMemberships()) return 0;
    const rows = this.ctx.storage.sql.exec<{ account_id: string; member_id: string; status: string; membership_revision: number }>("SELECT account_id,member_id,status,membership_revision FROM _gonvex_control_plane_membership_outbox ORDER BY membership_revision,account_id LIMIT 1000").toArray();
    const batch = rows.map((row) => ({ accountId: row.account_id, memberId: row.member_id, status: row.status, membershipRevision: row.membership_revision }));
    // X17f (#530 re-review): the ack deletes only rows no write touched while the push was in flight. Reducers change
    // role/permissions/status without bumping membership_revision, so a revision-based ack dropped such a write
    // unprojected. The rows read are stamped with this push's marker (synchronously with the read); a later write
    // re-stamps `updated_at` with its own time (the capture trigger), so its row survives the ack and is pushed next.
    const marker = -(Date.now() * 1024 + (this.membershipPushes++ % 1024));
    this.ctx.storage.sql.exec(`UPDATE _gonvex_control_plane_membership_outbox SET updated_at=? WHERE account_id IN (SELECT json_extract(value,'$.accountId') FROM json_each(?))`, marker, JSON.stringify(batch));
    await rpc<{ projectMemberships(project: string, tenant: string, rows: typeof batch): Promise<number> }>(this.env.CONTROL, "control").projectMemberships(this.kernel.module!.projectId, this.ctx.id.name ?? "", batch);
    this.ctx.storage.sql.exec(`DELETE FROM _gonvex_control_plane_membership_outbox WHERE updated_at=? AND account_id IN (SELECT json_extract(value,'$.accountId') FROM json_each(?))`, marker, JSON.stringify(batch));
    return rows.length;
  }
  private async runScheduledReducer(run: DurableRun) {
    const session = run.actor.kind === "system" ? systemSession(this.kernel.module!.projectId, this.ctx.id.name ?? "")
      : await rpc<{ tenantSessionForAccount(p: string, t: string, a: string): Promise<ActionSession> }>(this.env.CONTROL, "control").tenantSessionForAccount(this.kernel.module!.projectId, this.ctx.id.name ?? "", run.actor.accountId);
    const report = await this.callWithLane({ v: 1, function: run.function, kind: "reducer", args: run.args, session,
      provenance: run.provenance as unknown as TenantCallRequest["provenance"], allowInternal: true }, "scheduled");
    return report.ok ? { ok: true as const } : { ok: false as const, error: report.error };
  }
  private async finished(finished: CallFinished): Promise<void> {
    const reply = finished.reply;
    if (!reply) return;
    let text = finished.ok ? `{"type":"action.result","id":${JSON.stringify(reply.id)},"path":${JSON.stringify(reply.path)},"result":${finished.value ?? "null"}${finished.committedRevision === undefined ? "" : `,"committedRevision":${finished.committedRevision}`}}`
      : frames.actionError(reply.id, reply.path, finished.error ?? "action failed");
    if (reply.traceJson) text = text.slice(0, -1) + `,"trace":${reply.traceJson}}`;
    const receipt = await rpc<{ settleActionReply(target: typeof reply, text: string): Promise<{ v: 1; status: "enqueued" | "obsolete" }> }>(this.env.GATEWAY, reply.host)
      .settleActionReply(reply, text);
    if (receipt?.v !== 1 || (receipt.status !== "enqueued" && receipt.status !== "obsolete")) throw new Error("Action reply settlement unsupported");
  }
  async call(request: TenantCallRequest) {
    return this.callWithLane(request, "interactive");
  }
  private async callWithLane(request: TenantCallRequest, lane: "interactive" | "scheduled") {
    if (request.kind === "query") {
      try {
        const tenant = this.sessionFromAction(request.session);
        const value = await executeQuery(this.queries.ports, tenant, request.function, request.args, { allowInternal: request.allowInternal, delegatedAgent: request.provenance.channel === "agent" });
        return { ok: true as const, value };
      } catch (error) { return { ok: false as const, error: (error as Error).message, transient: false }; }
    }
    const queued = Date.now();
    let started = queued;
    const outcome = await this.kernel.reducers.serial(async () => {
      started = Date.now();
      const admissionError = writeAdmissionError(() => this.kernel.migrator.gateClosed());
      if (admissionError) return { ok: false as const, error: admissionError.message, transient: retryable(admissionError.class) };
      this.kernel.storage.arm({ provenance: publicInfo(request.provenance), afterSuccess: (db) => { flushReferences(db); } });
      try {
        const report = await this.kernel.invoke({ function: request.function, kind: "reducer", args: request.args, identity: actionIdentity(request.session), anonymous: isAnonymous(request.session), invocation: publicInfo(request.provenance), hostProvenance: persisted(request.provenance), lane });
        const commit = this.kernel.storage.takeReport();
        if (report.ok && commit?.committed && commit.txLog !== undefined && commit.txLog.changes.length > 0) {
          this.scheduleLiveWlp1Commit(commit.txLog);
        }
        const committedRevision = commit?.notice?.revision ?? (commit?.txLog !== undefined && commit.txLog.changes.length > 0 ? commit.txLog.seq : undefined);
        return report.ok ? { ok: true as const, value: report.value ?? "null", committedRevision } : { ok: false as const, error: report.error?.message ?? "call failed", transient: report.error?.retryable ?? false };
      } finally { this.kernel.storage.disarm(); }
    });
    slowCallLog("tool", request.function, queued, started);
    if (outcome.ok) {
      const notified = this.kernel.reducers.serial(async () => { await this.scheduler?.notify(); });
      // X13c: an Action's tool or `ctx.functions` Reducer answers once its commit is durable (the platform
      // holds this reply until then), as Rust's `call_reducer` returns after its commit and feeds sockets
      // asynchronously. Waiting for this turn of the serial queue made the answer wait behind the commit's
      // own delivery and any replica open queued after it (~0.1 s per tool call on dev). The scheduler is
      // still notified in queue order; a scheduled run keeps the old order.
      if (lane === "scheduled") await notified;
      else this.ctx.waitUntil(notified.catch((error) => console.error("scheduler: notify after tool call failed", error)));
    }
    return outcome;
  }
  private sessionFromAction(s: ActionSession): TenantSession {
    return {
      identity: { projectId: s.projectId, account: { id: s.account.id, email: s.account.email ?? "", name: s.account.name ?? "", avatarUrl: s.account.avatarUrl ?? "", emailVerified: false, provider: "" } },
      route: { projectId: s.projectId, tenantId: s.tenantId, databaseUrl: "" },
      member: { id: s.member.id, accountId: s.member.accountId ?? s.account.id, status: s.member.status ?? "", role: s.member.role ?? "", displayName: s.member.displayName ?? "", avatarUrl: "", permissions: (s.member.permissions ?? {}) as TenantSession["member"]["permissions"], membershipRevision: 0 },
      anonymous: s.account.id === "", admissionRevision: 0, delegation: (s.delegation ?? null) as TenantSession["delegation"], developerSession: (s.developerSession ?? null) as TenantSession["developerSession"],
    };
  }
  async claimCall(request: ClaimRequest) { await this.setupScheduled(); return this.calls!.claim(request); }
  async renewCall(request: RenewRequest) { await this.setupScheduled(); return this.calls!.renew(request); }
  async completeCall(request: CompleteRequest) { await this.setupScheduled(); return this.calls!.complete(request); }
  async beginCall(request: { v: 1; session: ActionSession; path: string; args: unknown; provenance?: unknown }) { await this.setupScheduled(); return this.calls!.begin(request); }
  /** X13: a direct agent call the Action Worker runs inline (`ActionCalls.start`). */
  async startCall(request: { v: 1; session: ActionSession; path: string; args: unknown; provenance?: unknown; owner: string }) {
    if (this.hostStarts.has(request.owner)) this.hostStarts.set(request.owner, true);
    await this.setupScheduled(); return this.calls!.start(request, request.owner);
  }
  async releaseCall(request: { v: 1; id: string; attempt: number }) { await this.setupScheduled(); return this.calls!.release(request); }
  async renewRun(request: { v: 1; claim: Parameters<Scheduler["renew"]>[0] }) { await this.setupScheduled(); return this.scheduler!.renew(request.claim); }
  async completeRun(request: { v: 1; claim: Parameters<Scheduler["complete"]>[0]; outcome: Parameters<Scheduler["complete"]>[1] }) { await this.setupScheduled(); return this.scheduler!.complete(request.claim, request.outcome); }
  async schedule(request: ScheduleRequest) { await this.setupScheduled(); return this.scheduler!.enqueue({ function: request.function, args: request.args, runAtUnixMs: request.runAtUnixMs, provenance: request.provenance, coalesce: request.coalesce, jobId: request.id }); }
  protected override committed(call: CommittedCall): void {
    super.committed(call);
    this.notifyScheduled();
    if (call.txLog !== undefined && call.txLog.changes.length > 0) {
      this.scheduleLiveWlp1Commit(call.txLog);
    }
  }
  override async serviceCall(grant: ServiceGrant, call: ServiceTenantCall): Promise<ServiceTenantOutcome> {
    if (call.kind === "reducer") return super.serviceCall(grant, call);
    const tenant = serviceSession(grant);
    if (call.kind === "query") {
      try { return { ok: true, result: await executeQuery(this.queries.ports, tenant, call.path, call.args, { allowInternal: true }) }; }
      catch (error) { return { ok: false, error: (error as Error).message }; }
    }
    const session = actionSession(tenant);
    if (call.reply) session.reply = call.reply;
    const result = await this.env.ACTIONS.call({ session, path: call.path, args: call.args, allowInternal: true, inline: !call.reply,
      provenance: directProvenance(session, grant.channel ?? "api", call.id, this.kernel.module!.artifactHash) });
    if ("pending" in result) {
      if (!call.reply) throw new Error("awaited service Action returned a pending execution");
      return { ok: true, result: "null", pending: true };
    }
    return result.ok ? { ok: true, result: result.value, ...(result.committedRevision === undefined ? {} : { committedRevision: result.committedRevision }) } : { ok: false, error: result.error };
  }

  // K06 admission returns the same Member plus its snapshot revision for both consumers.
  override async admit(accountId: string, options?: AdmitOptions) {
    const admitted = await super.admit(accountId, options);
    if (!admitted) return null;
    const { admissionRevision, ...member } = admitted;
    return { ...admitted, member, revision: admissionRevision };
  }
  async acceptInvitation(acceptance: Parameters<TenantMemberships["acceptInvitation"]>[0]) {
    return this.memberships.acceptInvitation(acceptance, this.kernel.module!.projectId, this.ctx.id.name ?? "");
  }
  activeMemberAccounts(ids: string[]) { return this.memberships.activeMemberAccounts(ids); }
  memberById(id: string) { return this.memberships.memberById(id); }
  memberAccounts(ids: string[]) { return this.memberships.memberAccounts(ids); }
  passwordResetAuthority(callerAccountId: string, id: string) { return this.memberships.passwordResetAuthority(callerAccountId, id); }
  memberByAccount(accountId: string) { return this.memberships.memberByAccount(accountId); }
  activeMemberCount() { return this.memberships.activeMemberCount(); }
  writeMembership(write: Parameters<TenantMemberships["writeMembership"]>[0]) { return this.memberships.writeMembership(write); }

  override async activate(projectId: string, manifest: Record<string, unknown>, planId: string | null): Promise<{ ok: true }> {
    if (this.env.GONVEX_TOPOLOGY_TRANSITION === "1") {
      const module = manifest.module as { hash?: unknown; generation?: unknown } | undefined;
      const active = this.kernel.module;
      if (planId || active?.projectId !== projectId || active.artifactHash !== module?.hash || active.generation !== artifactFormat(module?.generation))
        throw new Error("topology bridge cannot change the active Tenant release");
      return { ok: true }; // An already-active pin needs no manifest rewrite.
    }
    const result = await super.activate(projectId, manifest, planId);
    this.liveTableCatalog = undefined;
    return result;
  }
  async provision(projectId: string, _tenantId: string): Promise<void> {
    if (this.env.GONVEX_TOPOLOGY_TRANSITION === "1") throw new Error("tenant provisioning waits for topology maintenance");
    if (this.ctx.storage.kv.get<{ phase: string }>(IMPORT_KEY)?.phase === "copying") throw new Error("P03 tenant import is incomplete");
    this.ctx.storage.kv.put(PROJECT_KEY, projectId);
    const release = releases[projectId];
    if (!release) throw new Error(`project ${JSON.stringify(projectId)} has no active TypeScript module`);
    await this.activate(projectId, release.manifest, bakedPlanId(release) ?? null);
  }
  /** Authenticated development router only; it uses this object's real SQLite and serial queue. */
  async assemblyTransfer(request: Request): Promise<Response> {
    if (!transferAllowed(this.env, this.ctx.id.name ?? "")) return new Response(null, { status: 404 });
    return this.kernel.reducers.serial(async () => {
      const response = await transferIntoTenant(this.ctx, request, !!this.kernel.module || this.ctx.storage.kv.get(PROJECT_KEY) !== undefined);
      // Import may have cleared the lazily created file tables on this same instance.
      // The serial queue is not a Reducer transaction; initialize before reducers resume.
      if (response.ok && this.ctx.storage.kv.get<{ phase: string }>(IMPORT_KEY)?.phase === "ready") this.files.ensureSchema();
      this.kernel.storage.invalidateSchema();
      this.liveTableCatalog = undefined;
      return response;
    });
  }
  async operatorApplyRelease(planId: string, projectId?: string) {
    if (this.env.GONVEX_TOPOLOGY_TRANSITION === "1") throw new Error("release plans wait for topology maintenance");
    const importing = this.ctx.storage.kv.get<{ phase: string }>(IMPORT_KEY);
    if (importing?.phase === "copying") throw new Error("P03 tenant import is incomplete");
    if (projectId) this.ctx.storage.kv.put(PROJECT_KEY, projectId);
    const status = await this.kernel.reducers.serial(() => this.operator.applyRelease(planId));
    await this.activateProvisioned(status);
    return status;
  }
  private async activateProvisioned(status: Awaited<ReturnType<typeof this.kernel.migrator.status>>): Promise<void> {
    if (status.state !== "done" || this.kernel.module) return;
    const project = this.ctx.storage.kv.get<string>(PROJECT_KEY);
    if (!project) return;
    const release = releases[project];
    // A plan's chunks come from the plan store, so an object still on the previous Worker version can
    // finish it. That version's baked catalog lacks the new release: answering `done` here made the
    // sync succeed with no module served until the code update reset this object (X03, run8).
    if (!release || bakedPlanId(release) !== status.planId) throw new Error(`${TENANT_RELEASE_PENDING}: project ${JSON.stringify(project)}, plan ${status.planId}`);
    await super.activate(project, release.manifest, null); await this.setupScheduled();
  }
  async operatorMigrationStatus() { const status = await this.kernel.migrator.status(); await this.activateProvisioned(status); return status; }
  async operatorLedger() { return this.kernel.migrator.ledger(); }
  async operatorServedModule(projectId: string): Promise<ServedModule | null> {
    const module = this.kernel.module;
    return module?.projectId === projectId ? { projectId, hash: module.artifactHash, generation: module.generation, functions: module.functions.size, loadMs: 0, error: null } : null;
  }
  async operatorActivateRelease(event: { projectId: string; hash: string; generation: number }): Promise<boolean> {
    const release = releases[event.projectId];
    if (!release || release.hash !== event.hash || release.generation !== event.generation) return false;
    const artifact = release.manifest.module as { generation?: unknown } | undefined;
    if (this.env.GONVEX_TOPOLOGY_TRANSITION === "1") return this.kernel.module?.projectId === event.projectId
      && this.kernel.module.artifactHash === event.hash && this.kernel.module.generation === artifactFormat(artifact?.generation);
    if (this.kernel.module?.projectId !== event.projectId || this.kernel.module.artifactHash !== event.hash) await super.activate(event.projectId, release.manifest, null);
    await this.setupScheduled();
    return this.kernel.module?.artifactHash === event.hash;
  }
  async operatorModuleReloaded(event: { projectId: string; hash: string; generation: number; clientContract: number | null }): Promise<void> {
    const info = { artifactHash: event.hash, clientContract: event.clientContract };
    await Promise.all((await this.registeredGateways()).map((name) => rpc<GatewayRpc>(this.env.GATEWAY, name).moduleReloaded(event.projectId, info)));
  }
  /** Backups (backups.ts): a consistent snapshot of this tenant, serialized after every queued Reducer. */
  async operatorSnapshot(prefix: string) {
    const bucket = this.backups();
    return this.kernel.reducers.serial(() => snapshotObject(this.ctx, bucket, prefix, { kind: "tenant", name: this.ctx.id.name ?? "", source: this.env.GONVEX_RUNTIME_VERSION ?? "" }));
  }
  /** One step of filling this (empty) tenant from a snapshot; `operatorRestoreFinish` resets it afterwards. */
  async operatorRestoreStep(prefix: string) {
    const bucket = this.backups();
    return this.kernel.reducers.serial(() => restoreStep(this.ctx, bucket, prefix));
  }
  async operatorRestoreFinish() {
    await finishRestore(this.ctx);
    this.ctx.abort("tenant restored from a snapshot");
  }
  /** Restore drills: wipes this scratch object after its restore was verified. */
  async operatorRestoreDiscard() {
    await this.kernel.reducers.serial(() => discardRestore(this.ctx));
    this.ctx.abort("restore drill discarded");
  }
  private backups(): R2Bucket {
    const bucket = (this.env as { BACKUPS?: R2Bucket }).BACKUPS;
    if (!bucket) throw new Error("no BACKUPS bucket is bound to the runtime");
    return bucket;
  }
  private checkpointsAlarmEnabled(): boolean {
    return this.env.GONVEX_CHECKPOINTS_ENABLED === "1" && Boolean(this.env.CHECKPOINTS);
  }
  private checkpointDue(intervalMs: number): number {
    if (this.checkpointNextRunAt !== null) return this.checkpointNextRunAt;
    const stored = this.ctx.storage.kv.get<number>(CHECKPOINT_ALARM_KEY);
    return stored ?? (this.openedAt + intervalMs);
  }
  private compactor(): CheckpointCompactor {
    return (this.checkpointCompactor ??= new CheckpointCompactor(this.ctx.storage));
  }
  private syncCheckpointSeq(): { rowsRead: number; rowsWritten: number } {
    const sql = this.ctx.storage.sql;
    ensureTxLogSchema(sql);
    let rowsRead = 0;
    let rowsWritten = 0;
    const currentSeq = readTxSeq(sql);
    rowsRead += 1;
    // Bridge legacy trigger-based `_gonvex_sync_clock` revisions into `_gonvex_tx_seq` when higher.
    const hasClock = sql.exec("SELECT 1 FROM sqlite_master WHERE type='table' AND name='_gonvex_sync_clock'");
    rowsRead += hasClock.rowsRead;
    if (hasClock.toArray().length > 0) {
      const clockCur = sql.exec("SELECT revision FROM _gonvex_sync_clock WHERE singleton=1");
      rowsRead += clockCur.rowsRead;
      const clockRow = clockCur.toArray()[0] as { revision?: number } | undefined;
      const clockRev = typeof clockRow?.revision === "number" ? clockRow.revision : 0;
      if (clockRev > currentSeq) {
        const upd = sql.exec("UPDATE _gonvex_tx_seq SET seq=? WHERE singleton=1", clockRev);
        rowsWritten += upd.rowsWritten;
      }
    }
    return { rowsRead, rowsWritten };
  }
  private async runCheckpointAlarm(now: number, intervalMs: number, minSeqDelta: number): Promise<TenantCompactReport> {
    const nextAt = now + intervalMs;
    this.checkpointNextRunAt = nextAt;
    this.ctx.storage.kv.put(CHECKPOINT_ALARM_KEY, nextAt);
    return this.operatorCompactCheckpoints({ minSeqDelta, nowMs: now });
  }
  /**
   * Computes a live admitted member's authoritative checkpoint visibility scope (`"admin"`, `"class-<hash>"`, or `"public"`)
   * from the tenant's active `VisibilityPlan`s and compiled `VisibilityClass`es, for embedding in signed `wlt1.` tokens.
   */
  async checkpointVisibilityClass(session: TenantSession): Promise<CheckpointVisibilityAssignment> {
    if (session.anonymous) return { visibilityClass: "public", isAdmin: false };
    const stored = this.ctx.storage.kv.get<StoredModule>(MODULE_KEY);
    const tenantId = this.ctx.id.name ?? session.route.tenantId;
    return this.kernel.reducers.serial(() =>
      snapshotRunner(this.kernel.storage)((db) =>
        computeMemberCheckpointVisibilityClass(db, stored?.manifest ?? null, session, this.delivery.registry, tenantId),
      ),
    );
  }
  private loadActiveMemberSessions(projectId: string, tenantId: string): { readonly sessions: TenantSession[]; readonly rowsRead: number } {
    const sql = this.ctx.storage.sql;
    const hasMembers = sql.exec("SELECT 1 FROM sqlite_master WHERE type='table' AND name='members'");
    let rowsRead = hasMembers.rowsRead;
    if (hasMembers.toArray().length === 0) return { sessions: [], rowsRead };
    const cur = sql.exec<{
      id: string;
      account_id: string;
      status: string;
      display_name: string;
      avatar_url: string | null;
      role: string;
      permissions: string | null;
      membership_revision: number;
    }>(
      "SELECT id, account_id, status, display_name, avatar_url, role, permissions, membership_revision FROM members WHERE status = 'active' LIMIT 1000",
    );
    const rows = cur.toArray();
    rowsRead += cur.rowsRead;
    const sessions: TenantSession[] = [];
    for (let i = 0; i < rows.length; i++) {
      const r = rows[i]!;
      let permissions: TenantSession["member"]["permissions"] = {};
      try {
        permissions = JSON.parse(String(r.permissions || "{}")) as TenantSession["member"]["permissions"];
      } catch {
        permissions = {};
      }
      sessions.push({
        identity: {
          projectId,
          account: { id: String(r.account_id), email: "", emailVerified: true, name: String(r.display_name ?? ""), avatarUrl: String(r.avatar_url ?? ""), provider: "" },
        },
        route: { projectId, tenantId, databaseUrl: `do://tenant/${tenantId}` },
        member: {
          id: String(r.id),
          accountId: String(r.account_id),
          status: String(r.status),
          displayName: String(r.display_name ?? ""),
          avatarUrl: String(r.avatar_url ?? ""),
          role: String(r.role),
          permissions,
          membershipRevision: Number(r.membership_revision ?? 0),
        },
        admissionRevision: 0,
        delegation: null,
        developerSession: null,
        anonymous: false,
      });
    }
    return { sessions, rowsRead };
  }
  /**
   * Phase 3: Compacts replicated tables via `SqlStorageCursor.raw()` directly into immutable R2
   * `WLP1` pages + manifest (`latest.json` swapped last). Tables are classified strictly by their
   * compiled `VisibilityPlan` (`public` vs `admin` vs pre-filtered `class-<hash>` partitions).
   * Does not hold the reducer serial queue across R2 network I/O, so writers are never blocked across page uploads.
   */
  async operatorCompactCheckpoints(options?: TenantCompactOptions): Promise<TenantCompactReport> {
    const bucket = this.env.CHECKPOINTS;
    if (!bucket) throw new Error("no CHECKPOINTS bucket is bound to the runtime");
    const syncStats = this.syncCheckpointSeq();
    const tenantId = this.ctx.id.name ?? "";
    let tables: readonly CheckpointTableSpec[];
    let discoverRowsRead = 0;
    let defaultScope: "admin" | undefined;
    let unscopedKeys: boolean | undefined;
    let releaseClassHandles: (() => void) | undefined;

    try {
      if (options?.tables && options.tables.length > 0) {
        tables = options.tables;
      } else {
        const stored = this.ctx.storage.kv.get<StoredModule>(MODULE_KEY);
        const discovered = discoverCheckpointTables(this.ctx.storage.sql, stored?.manifest ?? null);
        discoverRowsRead = discovered.rowsRead;
        if (!discovered.hasVisibilityPlans) {
          tables = discovered.tables;
          // Fail-closed: tables without declared VisibilityPlans are tagged admin-only on unscoped legacy keys.
          defaultScope = "admin";
          unscopedKeys = true;
        } else {
          const allSpecs: CheckpointTableSpec[] = [...discovered.tables];
          if (options?.compactClasses !== false && discovered.restrictedTables.length > 0 && stored?.manifest) {
            const loaded = this.loadActiveMemberSessions(stored.projectId, tenantId);
            discoverRowsRead += loaded.rowsRead;
            if (loaded.sessions.length > 0) {
              const built = await this.kernel.reducers.serial(() =>
                snapshotRunner(this.kernel.storage)((db) =>
                  buildClassCheckpointSpecs(
                    db,
                    stored.manifest,
                    discovered.restrictedTables,
                    loaded.sessions,
                    this.delivery.registry,
                    tenantId,
                  ),
                ),
              );
              releaseClassHandles = built.release;
              for (let i = 0; i < built.specs.length; i++) allSpecs.push(built.specs[i]!);
            }
          }
          tables = allSpecs;
        }
      }
      const result = await this.compactor().compact({
        tenantId,
        bucket,
        tables,
        ...(defaultScope !== undefined ? { defaultScope } : {}),
        ...(unscopedKeys !== undefined ? { unscopedKeys } : {}),
        ...(options?.pageRows !== undefined ? { pageRows: options.pageRows } : {}),
        ...(options?.nowMs !== undefined ? { nowMs: options.nowMs } : {}),
        ...(options?.minSeqDelta !== undefined ? { minSeqDelta: options.minSeqDelta } : {}),
        ...(options?.force !== undefined ? { force: options.force } : {}),
        ...(options?.retainCheckpoints !== undefined ? { retainCheckpoints: options.retainCheckpoints } : {}),
      });
      return {
        ...result,
        rowsRead: syncStats.rowsRead + discoverRowsRead + result.rowsRead,
        rowsWritten: syncStats.rowsWritten,
        tablesCompacted: tables.length,
      };
    } finally {
      releaseClassHandles?.();
    }
  }
  async operatorCheckpointStatus(): Promise<TenantCheckpointStatus> {
    return {
      enabled: this.checkpointsAlarmEnabled(),
      bucketBound: Boolean(this.env.CHECKPOINTS),
      state: await this.compactor().loadState(),
    };
  }
  private readTxSeqIfPresent(): number {
    const sql = this.ctx.storage.sql;
    const exists = sql
      .exec("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_gonvex_tx_seq'")
      .raw<[number]>()
      .next();
    return exists.done ? 0 : readTxSeq(sql);
  }
  /** Phase 2d: read-only TxLog status (`GET /_gonvex/tx-log/status`). Writes 0 SQL rows. */
  async operatorTxLogStatus(): Promise<TxLogStatus> {
    const mode = this.txLogController.getMode();
    return {
      mode,
      txSeq: this.readTxSeqIfPresent(),
      legacyTriggerCount: listLegacySyncTriggers(this.ctx.storage.sql).length,
      txLogEnabled: mode !== "triggers",
    };
  }
  /** Phase 2d: parity check between `_gonvex_tx_changes` and `_gonvex_sync_changes` without changing mode. */
  async operatorTxLogVerify(options?: TxLogVerifyRequest): Promise<TxLogVerifyResult> {
    return this.kernel.reducers.serial(async () => {
      const parity = this.txLogController.verifyParity(options?.sinceTxSeq ?? 0, options?.sinceSyncRevision ?? 0);
      return {
        ...parity,
        mode: this.txLogController.getMode(),
        legacyTriggerCount: listLegacySyncTriggers(this.ctx.storage.sql).length,
      };
    });
  }
  /** Phase 2d: serialized mode transition (`triggers` <-> `dual` <-> `triggerless`) with parity guard. */
  async operatorTxLogMode(options: TxLogModeRequest): Promise<TxLogModeResult> {
    return this.kernel.reducers.serial(async () => {
      const sql = this.ctx.storage.sql;
      if (options.mode === "dual") {
        const mode = this.txLogController.enableDualMode();
        return {
          ok: true,
          status: 200,
          mode,
          txSeq: this.readTxSeqIfPresent(),
          legacyTriggerCount: listLegacySyncTriggers(sql).length,
          txLogEnabled: true,
        };
      }
      if (options.mode === "triggerless") {
        const parity = this.txLogController.verifyParity(options.sinceTxSeq ?? 0, options.sinceSyncRevision ?? 0);
        if (!parity.ok && options.force !== true) {
          const currentMode = this.txLogController.getMode();
          return {
            ok: false,
            status: 409,
            error: `tx-log parity check failed (txLogCount=${parity.txLogCount}, syncLogCount=${parity.syncLogCount}); pass force=true to override`,
            mode: currentMode,
            txSeq: parity.txSeq,
            legacyTriggerCount: listLegacySyncTriggers(sql).length,
            txLogEnabled: currentMode !== "triggers",
            parity,
          };
        }
        const cut = this.txLogController.cutoverToTriggerless();
        this.kernel.capture.state.invalidate();
        this.kernel.storage.invalidateSchema();
        return {
          ok: true,
          status: 200,
          mode: cut.mode,
          txSeq: this.readTxSeqIfPresent(),
          legacyTriggerCount: listLegacySyncTriggers(sql).length,
          txLogEnabled: true,
          triggersDropped: cut.triggersDropped,
          parity,
        };
      }
      const mode = this.txLogController.rollbackToTriggers();
      this.kernel.capture.state.invalidate();
      this.kernel.storage.invalidateSchema();
      return {
        ok: true,
        status: 200,
        mode,
        txSeq: this.readTxSeqIfPresent(),
        legacyTriggerCount: listLegacySyncTriggers(sql).length,
        txLogEnabled: false,
      };
    });
  }
  private liveWlp1Catalog(): LiveTableCatalog {
    const generation = this.kernel.storage.catalog.generation;
    const artifactHash = this.kernel.module?.artifactHash ?? "";
    if (
      this.liveTableCatalog !== undefined &&
      this.liveTableCatalog.generation === generation &&
      this.liveTableCatalog.artifactHash === artifactHash
    ) {
      return this.liveTableCatalog.catalog;
    }
    const stored = this.ctx.storage.kv.get<StoredModule>(MODULE_KEY);
    const catalog = buildLiveTableCatalog(this.ctx.storage.sql, stored?.manifest ?? null, defaultTxTableId);
    this.liveTableCatalog = { generation, artifactHash, catalog };
    return catalog;
  }

  /**
   * Synchronously reads touched rows & encodes WLP1 binary batches while holding the commit turn,
   * then enqueues ordered per-gateway `deliverWlp1` RPCs via `ctx.waitUntil`.
   */
  private scheduleLiveWlp1Commit(txLog: TxLogCommitSummary): void {
    if (!this.delivery.hasPackedSubscribers()) return;
    const catalog = this.liveWlp1Catalog();
    const connections = this.delivery.packedConnections();
    const prepared = prepareLiveWlp1Fanout(catalog, txLog.changes, connections);
    if (prepared === null) return;
    const tenantId = this.ctx.id.name ?? "";
    const fanout = buildWlp1DeliveryBatches(
      this.ctx.storage.sql,
      tenantId,
      txLog.seq,
      prepared.specs,
      txLog.changes,
      prepared.subscribers,
    );
    this.lastLiveWlp1Stats = fanout.stats;
    if (fanout.byHost.size === 0) return;
    const dispatched = this.dispatchWlp1Batches(fanout).then(
      () => undefined,
      (error) => console.error("delivery: live WLP1 commit fan-out failed", error),
    );
    this.wlp1LastDispatch = this.wlp1LastDispatch.then(() => dispatched, () => dispatched);
    this.ctx.waitUntil(dispatched);
  }

  /** Sends one `Wlp1DeliveryBatch` per gateway host in strict per-host commit order. */
  private dispatchWlp1Batches(fanout: Wlp1BatchFanoutResult): Promise<Wlp1DeliveryReceipt[]> {
    const deliveries: Promise<Wlp1DeliveryReceipt>[] = [];
    for (const [host, batch] of fanout.byHost) {
      const prev = this.wlp1HostQueues.get(host) ?? Promise.resolve();
      const send = prev.then(async () => {
        const gw = rpc<GatewayRpc>(this.env.GATEWAY, host);
        if (typeof gw.deliverWlp1 !== "function") {
          return { v: 1 as const, sockets: 0, skippedLegacy: 0 };
        }
        const receipt = await gw.deliverWlp1(batch);
        const addressed: string[] = [];
        for (let t = 0; t < batch.targets.length; t++) {
          const ids = batch.targets[t]!.connectionIds;
          for (let i = 0; i < ids.length; i++) addressed.push(ids[i]!);
        }
        if (addressed.length > 0) this.delivery.noteWlp1Accepted(addressed, batch.seq);
        return receipt;
      });
      const tail = send.then(() => undefined, () => undefined);
      this.wlp1HostQueues.set(host, tail);
      void tail.then(() => {
        if (this.wlp1HostQueues.get(host) === tail) this.wlp1HostQueues.delete(host);
      });
      deliveries.push(send);
    }
    return Promise.all(deliveries);
  }

  /** Resolves once all in-flight live WLP1 commit gateway RPCs have settled (tests and drains). */
  async settledWlp1(): Promise<void> {
    await this.wlp1LastDispatch;
  }

  /** Last live WLP1 commit fan-out counters (diagnostics and tests). */
  liveWlp1Stats(): Wlp1BatchFanoutResult["stats"] | null {
    return this.lastLiveWlp1Stats;
  }

  /**
   * Phase 2b: hoisted O(tables) WLP1 binary commit fan-out to gateways holding `packedPages` sockets.
   * Reads each touched table once, encodes each visibility class once, and sends 1 RPC per gateway.
   */
  async deliverWlp1Commit(
    specs: ReadonlyMap<number, FanoutTableSpec>,
    changes: readonly TxChange[],
    subscribers: readonly Wlp1Subscriber[],
    seq: number,
  ): Promise<{ readonly fanout: Wlp1BatchFanoutResult; readonly receipts: readonly Wlp1DeliveryReceipt[] }> {
    const tenantId = this.ctx.id.name ?? "";
    const fanout = buildWlp1DeliveryBatches(this.ctx.storage.sql, tenantId, seq, specs, changes, subscribers);
    const receipts = await this.dispatchWlp1Batches(fanout);
    return { fanout, receipts };
  }
  async operatorDeleteAll() {
    await this.ctx.storage.deleteAlarm();
    await this.ctx.storage.deleteAll();
    // The wipe must be durable before the reset: abort() discards writes the output gate has not
    // yet confirmed, and on the platform that silently restored every row of the "deleted" tenant.
    await this.ctx.storage.sync();
    this.ctx.abort(TENANT_DELETED_REASON);
  }
  async operatorListTables() { return this.operator.listTables(); }
  async operatorReadRows(table: string, query: RowsQuery) { return this.operator.readRows(table, query); }
  operatorInsertRow(table: string, payload: Record<string, unknown>) { return this.kernel.reducers.serial(() => this.operator.insertRow(table, payload)); }
  operatorUpdateRow(table: string, id: string, payload: Record<string, unknown>) { return this.kernel.reducers.serial(() => this.operator.updateRow(table, id, payload)); }
  operatorDeleteRow(table: string, id: string) { return this.kernel.reducers.serial(() => this.operator.deleteRow(table, id)); }
  operatorReplaceReferences(replacements: Record<string, string>, dryRun: boolean) { return this.kernel.reducers.serial(() => this.operator.replaceReferences(replacements, dryRun)); }
  async operatorActiveMembers() { return this.operator.activeMembers(); }
  operatorRevokeMember(id: string) { return this.kernel.reducers.serial(() => this.operator.revokeMember(id)); }
  /** DEV ONLY (contract-changes/0091): the P03 dev-transfer gate is checked here too, on this object's own name. */
  operatorRemapFiles(projectId: string, fromTenantId: string, dryRun: boolean): Promise<PortResult<FilesRemapResult>> {
    const tenantId = this.ctx.id.name ?? "";
    if (!transferAllowed(this.env, tenantId)) return Promise.resolve({ ok: false, status: 404, error: "file remap is not available on this deployment" });
    const registered = this.ctx.storage.kv.get<string>(PROJECT_KEY) ?? this.kernel.module?.projectId;
    if (!registered || registered !== projectId) return Promise.resolve({ ok: false, status: 409, error: "tenant does not belong to this project" });
    if (!this.files.configured) return Promise.resolve({ ok: false, status: 503, error: "storage is not configured" });
    return this.kernel.reducers.serial(async (): Promise<PortResult<FilesRemapResult>> => {
      try {
        return { ok: true, value: this.files.remapTenant({ fromTenantId, tenantId, projectId, dryRun }) };
      } catch (cause) {
        return { ok: false, status: 400, error: (cause as Error).message };
      }
    });
  }

  filesCall(...args: Parameters<FilesTenantRpc["filesCall"]>) { return this.filePort.filesCall(...args); }
  filesPrepareStore(...args: Parameters<FilesTenantRpc["filesPrepareStore"]>) { return this.filePort.filesPrepareStore(...args); }
  filesRecordStored(...args: Parameters<FilesTenantRpc["filesRecordStored"]>) { return this.filePort.filesRecordStored(...args); }
  filesReadTarget(...args: Parameters<FilesTenantRpc["filesReadTarget"]>) { return this.filePort.filesReadTarget(...args); }
  filesClaimUpload(...args: Parameters<FilesTenantRpc["filesClaimUpload"]>) { return this.filePort.filesClaimUpload(...args); }
  filesReleaseUpload(...args: Parameters<FilesTenantRpc["filesReleaseUpload"]>) { return this.filePort.filesReleaseUpload(...args); }
  filesCompleteUpload(...args: Parameters<FilesTenantRpc["filesCompleteUpload"]>) { return this.filePort.filesCompleteUpload(...args); }
  filesDownloadTarget(...args: Parameters<FilesTenantRpc["filesDownloadTarget"]>) { return this.filePort.filesDownloadTarget(...args); }
  async recordOverrun(commandId: string, path: string): Promise<"quarantined" | "committed" | "unrelated"> {
    const key = overrunMarkerKey(this.kernel.module?.artifactHash, commandId, path);
    const marker = this.ctx.storage.kv.get<{ commandId: string; path: string; artifact: string; revision: number }>(key);
    if (!marker || marker.commandId !== commandId || marker.path !== path || marker.artifact !== this.kernel.module?.artifactHash) return "unrelated";
    const committed = this.ctx.storage.sql.exec("SELECT 1 FROM _gonvex_sync_transactions WHERE revision>? AND origin_command_id=? LIMIT 1", marker.revision, commandId).toArray().length > 0;
    this.ctx.storage.kv.delete(key);
    if (committed) return "committed";
    this.kernel.recordOverrun(commandId, path);
    return "quarantined";
  }
  async fixtureFailRecoveryOnce():Promise<void>{
    if(!this.env.GONVEX_ASSEMBLY_FIXTURE_KEY)throw new Error("assembly fixture control disabled");
    this.fixtureRecoveryFailure=true;
  }
  async fixtureDeliveryState(){
    if(!this.env.GONVEX_ASSEMBLY_FIXTURE_KEY)throw new Error('assembly fixture control disabled');
    return {...this.delivery.stats,pendingInitials:this.delivery.pendingInitialCount()};
  }
  /** X13 fixture: how direct agent runs were run (no arguments, sessions or results). */
  /** X13i fixture: switch dev spans in this isolate; returns the lines captured since the last call. */
  async fixtureSpans(on: boolean) {
    if (!this.env.GONVEX_ASSEMBLY_FIXTURE_KEY) throw new Error("assembly fixture inspection disabled");
    return fixtureSpans(on === true);
  }
  async fixtureActionRuns(){
    if(!this.env.GONVEX_ASSEMBLY_FIXTURE_KEY)throw new Error('assembly fixture control disabled');
    return this.ctx.storage.sql.exec("SELECT state,attempts,substr(owner,1,7) AS owner,dispatch_count FROM _gonvex_st_action_runs ORDER BY created_at").toArray();
  }
  async fixtureEpoch(epoch: string): Promise<void> {
    await this.kernel.reducers.serial(async () => { this.ctx.storage.sql.exec("UPDATE _gonvex_sync_clock SET epoch=? WHERE singleton=1", epoch); });
  }
  async fixtureRestart(): Promise<void> { this.ctx.abort("assembly fixture: tenant restart"); }
  async fixtureChangeLog(offset = 0) {
    return this.kernel.reducers.serial(async () => ({
      clock: this.ctx.storage.sql.exec("SELECT epoch,revision,retained_revision FROM _gonvex_sync_clock WHERE singleton=1").toArray()[0],
      changes: this.ctx.storage.sql.exec("SELECT * FROM _gonvex_sync_changes ORDER BY revision,ordinal LIMIT 1000 OFFSET ?", offset).toArray(),
      transactions: this.ctx.storage.sql.exec("SELECT * FROM _gonvex_sync_transactions ORDER BY revision LIMIT 1000 OFFSET ?", offset).toArray(),
    }));
  }

}
