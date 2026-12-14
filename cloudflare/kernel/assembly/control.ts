// K22: K17 control adapter promoted to the serving runtime.
// All auth, Control writes and operator routes run K06/K19.
import { resolveTenant, tenantSessionForAccount as resolveActionSession } from "../../control/src/directory";
import { actionSession } from "./action-session";
import { OperatorControlObject } from "../../control/operator/object";
import type { AuthOutcome } from "../../control/src/auth";
import type { ControlConnection } from "../../control/src/types";
import type { ClientFrame, Json } from "../session/decode";
import { echoTrace } from "../session/protocol";
import { span } from "../delivery/spans";
import { familyAuthTime } from "../../control/src/reauth";
import { sha256Hex } from "../../control/src/util";
import { replicaEpoch } from "../session/directive";
import { deployedManifest, derivedOf } from "../../control/src/manifest-cache";
import type { Failure, FailureKind, Impersonation, ModuleInfo, Outcome, RevalidationItem, ServiceAuthOutcome, SessionIdentity, SocketView, TenantRoute, TenantSession } from "../session/ports";
import { type GatewayRpc, rpc } from "../session/rpc";
import { rememberBounded } from "../session/prewarm";
import type { ServiceControlOutcome } from "../principals/frames";
import type { ServiceGrant } from "../principals/grant";
import { discardRestore, finishRestore, restoreStep, snapshotObject } from "./snapshot";
import { tenantStub } from "./residency";
import { placementOfTenant } from "../../control/operator/regions";
import { edgeAuthSigningConfigured, mintEdgeTokenForSession, type EdgeAuthEnv, type MintedEdgeToken } from "./edge-auth";

/** `prewarmTenant`: one wake per tenant per interval per Control instance, a bounded map. */
export const PREWARM_TENANT_INTERVAL_MS = 10_000;
export const PREWARM_TENANT_MAX = 4_096;

/** K05's auth branches prefix this to an impersonation failure; K06's text already carries it. */
const IMPERSONATION_PREFIX = "impersonation grant is invalid, expired, revoked, or already used: ";

/** `auth.error.code` → the store error class K05 maps back to the same code (`authErrorCode`). */
function failureKind(code: string): FailureKind {
  if (code === "credential_rejected") return "InvalidSession";
  if (code === "member_removed") return "MemberNotFound";
  return "Other";
}

const failed = (outcome: AuthOutcome, strip = ""): Failure => {
  const message = outcome.message as { error?: string; code?: string };
  const text = message.error ?? "";
  return { ok: false, kind: failureKind(message.code ?? "transient"), message: strip && text.startsWith(strip) ? text.slice(strip.length) : text };
};

/** K05's tenant session shape (`anonymous` replaces K06's empty-account convention). */
function sessionOf(tenant: NonNullable<ControlConnection["tenant"]>): TenantSession {
  return { ...(tenant as unknown as TenantSession), anonymous: tenant.identity.account.id === "" };
}

function connectionOf(socket: SocketView): ControlConnection {
  const c = socket.connection;
  return {
    connectionId: socket.connectionId, projectId: c.projectId, identity: c.identity as ControlConnection["identity"],
    tenant: c.tenant as unknown as ControlConnection["tenant"], impersonationId: c.impersonationId, authToken: c.authToken,
  };
}

export class SessionControlObject extends OperatorControlObject {
  protected override publicationVersionReady(version: string): Promise<boolean> {
    return this.catalog().ready(version);
  }
  protected override async publicationVersionAbsent(version: string): Promise<boolean> {
    const serving = await this.catalog().serving(version);
    return !serving.runtime && !serving.actions;
  }
  private catalog(): import("./catalog-port").CatalogPort {
    const catalog=(this.env as unknown as {RUNTIME_CATALOG?:import("./catalog-port").CatalogPort}).RUNTIME_CATALOG;
    if(!catalog)throw new Error("runtime catalog service is not bound");
    return catalog;
  }
  protected override async runtimeNamespaceReady(version:string):Promise<boolean>{
    const probe="gonvex-topology-namespace";
    const identity=await this.catalog().identity(),active=this.syncs.activeReleases();
    if(identity.version!==version||Object.keys(identity.releases).length!==active.length
      ||active.some(release=>identity.releases[release.project]!==release.hash))return false;
    return await this.catalog().tenantId(probe)===this.env.TENANT.idFromName(probe).toString();
  }
  /** Tenant id -> when this instance last woke it for a page (`prewarmTenant`). */
  private readonly prewarmed = new Map<string, number>();
  /** The bound of `prewarmed` (a field so a test can lower it). */
  protected prewarmMax = PREWARM_TENANT_MAX;
  /**
   * The router asks this, without waiting, when a page of a tenant's subdomain opens its first socket
   * (kernel/session/prewarm.ts): the tenant object wakes while the Firebase sign-in runs, so the exchange's admission
   * of that tenant does not wait for a cold object. The selector resolves as `resolveTenant` does (exact id, else the
   * domain, of a provisioned, non-deleted, non-disabled tenant of the project; the same function). The tenant only
   * answers `ping()`.
   * At most once per tenant per `PREWARM_TENANT_INTERVAL_MS` per Control instance; unknown selectors do nothing.
   */
  /** Backups (backups.ts): a consistent snapshot of Control (accounts, identities, memberships, projects, catalog). */
  async operatorSnapshot(prefix: string) {
    return snapshotObject(this.ctx, this.backups(), prefix, { kind: "control", name: "control", source: (this.env as { GONVEX_RUNTIME_VERSION?: string }).GONVEX_RUNTIME_VERSION ?? "" });
  }
  async operatorRestoreStep(prefix: string) { return restoreStep(this.ctx, this.backups(), prefix); }
  async operatorRestoreFinish() {
    await finishRestore(this.ctx);
    this.ctx.abort("control restored from a snapshot");
  }
  async operatorRestoreDiscard() {
    await discardRestore(this.ctx);
    this.ctx.abort("restore discarded");
  }
  /** Every live tenant of every project (with recorded placement): what a backup and residency probe cover. */
  async operatorBackupTenants(): Promise<Array<{ projectId: string; tenantId: string; region: string | null; locationHint: string | null }>> {
    const stack = this.operatorConfig.jurisdiction ?? null;
    return this.sql.all<{ project_id: string; tenant_id: string; region: string | null; location_hint: string | null }>(
      `SELECT t.project_id, t.tenant_id,
              CASE WHEN r.tenant_id IS NULL THEN $1 ELSE r.region END AS region,
              r.location_hint
       FROM gonvex_runtime_tenants t
       LEFT JOIN gonvex_cf_tenant_regions r ON r.project_id = t.project_id AND r.tenant_id = t.tenant_id
       WHERE t.deleted_at IS NULL AND t.status NOT IN('deleted','disabled')
       ORDER BY t.project_id, t.tenant_id`,
      stack,
    ).map((row) => ({ projectId: row.project_id, tenantId: row.tenant_id, region: row.region ?? null, locationHint: row.location_hint ?? null }));
  }
  /** Multi-region `/storage/*` placement lookup for an active tenant (immutable after creation). */
  async tenantPlacement(projectId: string, tenantId: string): Promise<{ region: string | null; locationHint: string | null } | null> {
    const exists = this.sql.value(
      `SELECT 1 FROM gonvex_runtime_tenants
       WHERE project_id=$1 AND tenant_id=$2 AND deleted_at IS NULL AND status NOT IN('deleted','disabled')`,
      projectId,
      tenantId,
    );
    if (exists === undefined) return null;
    return placementOfTenant(this.sql, this.operatorConfig.jurisdiction ?? null, projectId, tenantId);
  }
  private backups(): R2Bucket {
    const bucket = (this.env as unknown as { BACKUPS?: R2Bucket }).BACKUPS;
    if (!bucket) throw new Error("no BACKUPS bucket is bound to the kernel");
    return bucket;
  }
  async prewarmTenant(projectId: string, selector: string): Promise<"warming" | "recent" | "unknown"> {
    if (typeof projectId !== "string" || typeof selector !== "string" || !projectId || !selector || projectId.length > 128 || selector.length > 63) return "unknown";
    // The same resolution as every tenant auth (`resolveTenant`): its refusals (unknown, deleted, disabled, no
    // database) all mean "nothing to wake".
    let route: TenantRoute;
    try { route = resolveTenant(this.context(), projectId, selector); } catch { return "unknown"; }
    const tenantId = route.tenantId;
    const now = Date.now(), last = this.prewarmed.get(tenantId);
    if (last !== undefined && now - last < PREWARM_TENANT_INTERVAL_MS) return "recent";
    rememberBounded(this.prewarmed, tenantId, now, this.prewarmMax);
    const started = Date.now();
    this.ctx.waitUntil(tenantStub<{ ping(): Promise<number> }>(this.env, tenantId, route).ping()
      .then(() => span("control.prewarm", { ms: Date.now() - started }), () => span("control.prewarm", { ms: Date.now() - started, failed: true })));
    return "warming";
  }

  private readonly assemblyInstance = crypto.randomUUID();
  async runtimeInstance(): Promise<string> { return this.assemblyInstance; }
  private auth(request: { token?: string; project?: string; tenant?: string; controlOnly?: boolean; public?: boolean; connectionId?: string; liveOnly?: boolean }): Promise<AuthOutcome> {
    return this.authenticate({
      id: "", token: request.token ?? null, project: request.project ?? null, tenant: request.tenant ?? null,
      controlOnly: request.controlOnly ?? false, public: request.public ?? false, connectionId: request.connectionId ?? "",
      ...(request.liveOnly ? { liveOnly: true } : {}),
    });
  }

  // ---- K17: service principals ------------------------------------------------------------

  /** `authenticate_service_principal` through K06's `auth` branch for `gvx_svc_`. */
  async serviceAuthenticate(token: string, project: string | undefined, tenant: string | undefined): Promise<ServiceAuthOutcome> {
    const outcome = await this.auth({ token, ...(project !== undefined ? { project } : {}), ...(tenant !== undefined ? { tenant } : {}) });
    if (outcome.service) return { ok: true, grant: outcome.service as ServiceGrant };
    return { ok: false, error: (outcome.message as { error?: string }).error ?? "" };
  }

  /** `service_control_call` (K06 `serviceCall`), as K05's port shape. */
  async serviceControl(grant: ServiceGrant, path: string, args: Json): Promise<ServiceControlOutcome> {
    const outcome = await this.serviceCall(grant, path, args);
    return outcome.ok ? { ok: true, value: outcome.value as Json } : { ok: false, error: outcome.error };
  }

  // ---- K05 ControlPort ----------------------------------------------------------------------

  async sessionProject(projectId: string): Promise<Outcome<null>> {
    const outcome = await this.auth({ project: projectId, controlOnly: true });
    return outcome.message.type === "auth.result" ? { ok: true, value: null } : failed(outcome);
  }

  async sessionIdentity(token: string, projectId: string | undefined): Promise<Outcome<SessionIdentity>> {
    const outcome = await this.auth({ token, ...(projectId !== undefined ? { project: projectId } : {}), controlOnly: true });
    if (outcome.message.type !== "auth.result" || !outcome.connection.identity) return failed(outcome);
    return { ok: true, value: outcome.connection.identity as SessionIdentity, ...this.sessionExpiry(token) };
  }

  /** X17j: the session's `expires_at`, so a gateway identity lease never outlives the token. */
  private sessionExpiry(token: string): { expiresAt?: number } {
    const trimmed = token.trim();
    if (!trimmed.startsWith("gvx_session_")) return {};
    const at = this.sql.value<number>("SELECT expires_at FROM gonvex_auth_sessions WHERE token_hash=$1 AND revoked_at IS NULL", sha256Hex(trimmed));
    return typeof at === "number" && Number.isFinite(at) ? { expiresAt: at } : {};
  }

  /** Computes the member's authoritative checkpoint visibility scope from the live Tenant DO (fail-closed fallback). */
  private async resolveCheckpointScope(session: TenantSession): Promise<{ readonly visibilityClass: string; readonly isAdmin: boolean }> {
    const roleIsAdmin = session.member.role === "admin" || session.member.role === "owner";
    const fallback = { visibilityClass: roleIsAdmin ? "admin" : "public", isAdmin: roleIsAdmin } as const;
    if (session.anonymous || !session.route.tenantId) return { visibilityClass: "public", isAdmin: false };
    try {
      const stub = tenantStub<{
        checkpointVisibilityClass?: (session: TenantSession) => Promise<{ readonly visibilityClass: string; readonly isAdmin: boolean }>;
      }>(this.env, session.route.tenantId, session.route);
      if (typeof stub.checkpointVisibilityClass !== "function") return fallback;
      const resolved = await stub.checkpointVisibilityClass(session);
      if (resolved && typeof resolved.visibilityClass === "string" && resolved.visibilityClass.length > 0 && typeof resolved.isAdmin === "boolean") {
        return resolved;
      }
      return fallback;
    } catch {
      return fallback;
    }
  }

  /** Opt-in Ed25519 edge session token minting for an already-admitted session (Phase 2c). */
  async mintEdgeSessionToken(session: TenantSession, options?: { expiresAtMs?: number }): Promise<MintedEdgeToken | null> {
    const scope = await this.resolveCheckpointScope(session);
    return mintEdgeTokenForSession(this.env as unknown as EdgeAuthEnv, session, {
      ...options,
      visibilityClass: scope.visibilityClass,
      isAdmin: scope.isAdmin,
    });
  }

  /**
   * Extends `/auth/*` with opt-in `POST /auth/edge-token` (exchanges an active `gvx_session_`
   * for a stateless Ed25519 `wlt1.` token) and augments `POST /auth/token` responses with
   * `edgeToken` when signing keys are configured. Legacy stacks without signing keys see 0 change.
   */
  override async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/auth/edge-token") {
      return this.handleEdgeTokenExchange(request, url);
    }
    const response = await super.fetch(request);
    if (
      url.pathname === "/auth/token" &&
      request.method === "POST" &&
      response.status === 200 &&
      edgeAuthSigningConfigured(this.env as unknown as EdgeAuthEnv)
    ) {
      return this.attachEdgeTokenToAuthResponse(response);
    }
    return response;
  }

  private async handleEdgeTokenExchange(request: Request, url: URL): Promise<Response> {
    const edgeEnv = this.env as unknown as EdgeAuthEnv;
    if (!edgeAuthSigningConfigured(edgeEnv)) {
      return Response.json({ error: "edge session tokens are not enabled" }, { status: 404, headers: { "cache-control": "no-store" } });
    }
    if (request.method !== "POST") {
      return new Response(null, { status: 405, headers: { allow: "POST", "cache-control": "no-store" } });
    }
    const authHeader = request.headers.get("authorization") ?? "";
    const bearerToken = authHeader.slice(0, 7).toLowerCase() === "bearer " ? authHeader.slice(7).trim() : "";
    if (!bearerToken) {
      return Response.json({ error: "Bearer session token is required" }, { status: 401, headers: { "cache-control": "no-store" } });
    }
    const body: Record<string, unknown> = (await request.json<Record<string, unknown>>().catch(() => ({}))) ?? {};
    const project = (typeof body.project === "string" ? body.project : url.searchParams.get("project") ?? "").trim() || undefined;
    const tenant = (typeof body.tenant === "string" ? body.tenant : url.searchParams.get("tenant") ?? "").trim() || undefined;

    const outcome = await this.sessionAuthenticate(bearerToken, project, tenant, { mintEdgeToken: true });
    if (!outcome.ok) {
      const status = outcome.kind === "MemberNotFound" || outcome.kind === "NoTenantMembership" ? 403 : 401;
      return Response.json({ error: outcome.message }, { status, headers: { "cache-control": "no-store" } });
    }
    if (!outcome.edgeToken) {
      return Response.json({ error: "session is not eligible for an edge token" }, { status: 403, headers: { "cache-control": "no-store" } });
    }
    const session = outcome.value;
    const expiresAt = outcome.edgeTokenExpiresAt ?? Date.now();
    const expiresIn = Math.max(0, Math.floor((expiresAt - Date.now()) / 1000));
    return Response.json(
      {
        edgeToken: outcome.edgeToken,
        tokenType: "Bearer",
        kid: edgeEnv.GONVEX_EDGE_AUTH_KID?.trim() ?? "",
        expiresAt,
        expiresIn,
        projectId: session.identity.projectId,
        tenantId: session.route.tenantId,
        memberId: session.member.id,
        visibilityClass: outcome.edgeVisibilityClass ?? "public",
        isAdmin: outcome.edgeIsAdmin ?? false,
      },
      { status: 200, headers: { "cache-control": "no-store" } },
    );
  }

  private async attachEdgeTokenToAuthResponse(response: Response): Promise<Response> {
    try {
      const payload = (await response.clone().json()) as Record<string, unknown>;
      const activeTenantId = typeof payload.activeTenantId === "string" ? payload.activeTenantId : "";
      const account = payload.account as { id?: unknown } | undefined;
      const tenants = Array.isArray(payload.tenants) ? (payload.tenants as Array<Record<string, unknown>>) : [];
      if (!activeTenantId || typeof account?.id !== "string" || !account.id) return response;
      let activeEntry: Record<string, unknown> | undefined;
      for (let i = 0; i < tenants.length; i++) {
        if (tenants[i]?.id === activeTenantId) {
          activeEntry = tenants[i];
          break;
        }
      }
      if (!activeEntry || typeof activeEntry.memberId !== "string") return response;
      const row = this.sql.get(
        "SELECT project_id FROM gonvex_runtime_tenants WHERE tenant_id=$1 AND deleted_at IS NULL LIMIT 1",
        activeTenantId,
      );
      const projectId = typeof row?.project_id === "string" ? row.project_id : "";
      if (!projectId) return response;
      if (typeof payload.accessToken !== "string") return response;
      const admission = this.sql.get(
        `SELECT idx.tenant_membership_revision, s.family_id
         FROM account_tenant_index idx JOIN gonvex_auth_sessions s ON s.account_id=idx.account_id
         WHERE idx.tenant_id=$1 AND idx.account_id=$2 AND s.project_id=$3
         AND s.token_hash=$4 AND s.revoked_at IS NULL LIMIT 1`,
        activeTenantId, account.id, projectId, sha256Hex(payload.accessToken),
      );
      if (!admission || typeof admission.family_id !== "string") return response;
      const memberRev = admission.tenant_membership_revision;
      const placement = await this.tenantPlacement(projectId, activeTenantId);
      const synthetic: TenantSession = {
        identity: {
          projectId,
          authenticatedAt: familyAuthTime(admission.family_id),
          account: { id: account.id, email: "", emailVerified: false, name: "", avatarUrl: "", provider: "" },
        },
        route: {
          projectId,
          tenantId: activeTenantId,
          databaseUrl: "",
          ...(placement?.region ? { region: placement.region } : {}),
          ...(placement?.locationHint ? { locationHint: placement.locationHint } : {}),
        },
        member: {
          id: activeEntry.memberId,
          accountId: account.id,
          status: "active",
          displayName: "",
          avatarUrl: "",
          role: typeof activeEntry.role === "string" ? activeEntry.role : "",
          permissions: (activeEntry.permissions ?? {}) as TenantSession["member"]["permissions"],
          membershipRevision: typeof memberRev === "number" && Number.isFinite(memberRev) ? memberRev : 0,
        },
        admissionRevision: 0,
        delegation: null,
        developerSession: null,
        anonymous: false,
      };
      const expiresAtMs = typeof payload.expiresAt === "number" ? payload.expiresAt : undefined;
      const scope = await this.resolveCheckpointScope(synthetic);
      const minted = await mintEdgeTokenForSession(
        this.env as unknown as EdgeAuthEnv,
        synthetic,
        {
          ...(expiresAtMs !== undefined ? { expiresAtMs } : {}),
          visibilityClass: scope.visibilityClass,
          isAdmin: scope.isAdmin,
        },
      );
      if (!minted) return response;
      const headers = new Headers(response.headers);
      headers.set("cache-control", "no-store");
      return Response.json(
        {
          ...payload,
          edgeToken: minted.token,
          edgeTokenExpiresAt: minted.expiresAtMs,
          edgeVisibilityClass: minted.visibilityClass,
          edgeIsAdmin: minted.isAdmin,
        },
        { status: response.status, headers },
      );
    } catch {
      return response;
    }
  }

  /** Socket admission must observe the current membership even before projection. */
  async sessionAuthenticate(
    token: string,
    projectId: string | undefined,
    tenant: string | undefined,
    options?: { liveOnly?: boolean; mintEdgeToken?: boolean },
  ): Promise<Outcome<TenantSession> & { expiresAt?: number; edgeToken?: string; edgeTokenExpiresAt?: number; edgeVisibilityClass?: string; edgeIsAdmin?: boolean }> {
    // An empty tenant asks for the first admitted one (`first_admitted_tenant`), as in K06's own branch.
    const started = Date.now();
    const outcome = await this.auth({ token, ...(projectId !== undefined ? { project: projectId } : {}), ...(tenant !== undefined ? { tenant } : {}),
      // A suspend/restore pair may still be awaiting projection. Never authorize
      // a socket from the account directory or a previous sign-in snapshot.
      liveOnly: true });
    span("control.rpc", { method: "sessionAuthenticate", ms: Date.now() - started });
    if (outcome.message.type !== "auth.result" || !outcome.connection.tenant) return failed(outcome);
    const session = sessionOf(outcome.connection.tenant);
    const expiry = this.sessionExpiry(token);
    if (options?.mintEdgeToken && edgeAuthSigningConfigured(this.env as unknown as EdgeAuthEnv)) {
      const scope = await this.resolveCheckpointScope(session);
      const minted = await mintEdgeTokenForSession(
        this.env as unknown as EdgeAuthEnv,
        session,
        {
          ...(expiry.expiresAt !== undefined ? { expiresAtMs: expiry.expiresAt } : {}),
          visibilityClass: scope.visibilityClass,
          isAdmin: scope.isAdmin,
        },
      );
      if (minted) {
        return {
          ok: true,
          value: session,
          ...expiry,
          edgeToken: minted.token,
          edgeTokenExpiresAt: minted.expiresAtMs,
          edgeVisibilityClass: minted.visibilityClass,
          edgeIsAdmin: minted.isAdmin,
        };
      }
    }
    return { ok: true, value: session, ...expiry };
  }

  async sessionImpersonation(token: string, projectId: string | undefined, tenant: string | undefined, connectionId: string): Promise<Outcome<Impersonation>> {
    const outcome = await this.auth({ token, ...(projectId !== undefined ? { project: projectId } : {}), ...(tenant !== undefined ? { tenant } : {}), connectionId });
    if (outcome.message.type !== "auth.result" || !outcome.connection.tenant) return failed(outcome, IMPERSONATION_PREFIX);
    const result = outcome.message.result as { impersonatorId?: string };
    return {
      ok: true,
      value: {
        session: sessionOf(outcome.connection.tenant),
        grantId: outcome.connection.impersonationId,
        actorAccountId: String(result.impersonatorId ?? ""),
        reconnectToken: outcome.connection.authToken,
      },
    };
  }

  async sessionPublicTenant(projectId: string, tenant: string): Promise<Outcome<TenantRoute>> {
    const outcome = await this.auth({ project: projectId, tenant, public: true });
    if (outcome.message.type !== "auth.result" || !outcome.connection.tenant) return failed(outcome);
    return { ok: true, value: outcome.connection.tenant.route };
  }

  /** One revalidation round: K06's per-connection `revalidate` (C.3.8 item 10). */
  async sessionRevalidate(items: RevalidationItem[]): Promise<boolean[]> {
    return Promise.all(items.map((item) => {
      const account = { id: item.accountId, email: "", emailVerified: false, name: "", avatarUrl: "", provider: "" };
      const tenant = item.tenantId
        ? ({ identity: { projectId: item.projectId, account }, route: { projectId: item.projectId, tenantId: item.tenantId, databaseUrl: "" } } as unknown as ControlConnection["tenant"])
        : null;
      return this.revalidate({
        connectionId: item.connectionId, projectId: item.projectId, identity: { projectId: item.projectId, account },
        tenant, impersonationId: item.impersonationId, authToken: item.token,
      });
    }));
  }

  /**
   * `scope:"control"` frames: one-shot Queries and writes through K06, with
   * the reference's completion (`ordered_control_completion`: result, then
   * `control.watermark`). Subscriptions answer their initial result only.
   */
  async sessionDispatch(socket: SocketView, frame: ClientFrame): Promise<string[]> {
    const started = Date.now();
    try { return await this.dispatchFrame(socket, frame); }
    finally { span("control.rpc", { method: "sessionDispatch", type: frame.type, path: "path" in frame && typeof frame.path === "string" ? frame.path : "", ms: Date.now() - started }); }
  }

  private async dispatchFrame(socket: SocketView, frame: ClientFrame): Promise<string[]> {
    const connection = connectionOf(socket);
    if ((frame.type === "query.subscribe" || frame.type === "query.call") && frame.path.startsWith("control.support.")) this.noteSupportInterest(connection.projectId, socket.host);
    const j = JSON.stringify;
    switch (frame.type) {
      case "query.call":
      case "query.subscribe": {
        const check = frame.type === "query.subscribe" ? await this.checkSubscribe(connection, frame.path) : { ok: true as const, value: null };
        const outcome = check.ok ? await this.query(connection, frame.path, frame.args ?? {}) : check;
        return [outcome.ok
          ? j({ type: "query.result", id: frame.id, path: frame.path, reason: "initial", result: outcome.value })
          : j({ type: "query.error", id: frame.id, path: frame.path, error: outcome.error })];
      }
      case "reducer.call":
      case "action.call": {
        const kind = frame.type === "reducer.call" ? "reducer" : "action";
        const trace = frame.trace ? { trace: echoTrace(frame.trace) } : {};
        const outcome = await this.write(connection, frame.path, frame.args ?? {}, frame.idempotencyKey ?? "", kind);
        if (!outcome.ok) {
          return [kind === "reducer"
            ? j({ type: "reducer.error", id: frame.id, path: frame.path, error: outcome.error, class: outcome.errorClass, retryable: outcome.errorClass === "transient" || outcome.errorClass === "unauthenticated", ...trace })
            : j({ type: "action.error", id: frame.id, path: frame.path, error: outcome.error, ...trace })];
        }
        const result = kind === "reducer"
          ? j({ type: "reducer.result", id: frame.id, path: frame.path, result: outcome.value, originCommandId: frame.id, ...trace })
          : j({ type: "action.result", id: frame.id, path: frame.path, result: outcome.value, ...trace });
        return [result, j({ type: "control.watermark", id: frame.id })];
      }
      default:
        return [];
    }
  }

  // ---- K05 ModulePort -------------------------------------------------------------------------

  /** X15: parsed once per manifest row version (`control/src/manifest-cache.ts`). Shared: never mutate it. */
  protected manifestOf(projectId: string): Record<string, unknown> | null {
    return deployedManifest(this.sql, projectId)?.manifest ?? null;
  }

  /** The deployed manifest (`/dev/manifest`). */
  async moduleManifest(projectId: string): Promise<Record<string, unknown> | null> {
    return this.manifestOf(projectId);
  }

  async moduleInfo(projectId: string): Promise<ModuleInfo | null> {
    const deployed = deployedManifest(this.sql, projectId);
    if (!deployed) return null;
    return derivedOf(deployed, "moduleInfo", (): ModuleInfo => {
      const module = (deployed.manifest.module ?? {}) as { hash?: string; files?: Record<string, string> };
      const contract = module.files?.["client-contract.json"];
      return { artifactHash: String(module.hash ?? ""), clientContract: contract ? (JSON.parse(atob(contract)) as { version: number }).version : null };
    });
  }

  /**
   * X15: a gateway's `watch` and the module read that must follow it, in one call. The holder is registered
   * before the read in this same turn, so a publication after the read still notifies it.
   */
  async watchModule(projectId: string, binding: string, id: string): Promise<ModuleInfo | null> {
    await this.watch(projectId, binding, id);
    return this.moduleInfo(projectId);
  }

  async moduleEpoch(projectId: string, databaseUrl: string): Promise<string> {
    const deployed = deployedManifest(this.sql, projectId);
    const epoch = (manifest: Record<string, unknown>) => {
      const module = (manifest.module ?? {}) as { hash?: string };
      return replicaEpoch({
        projectId, databaseUrl, functions: (manifest.functions ?? null) as Json, schema: (manifest.schema ?? null) as Json, moduleHash: String(module.hash ?? ""),
      });
    };
    if (!deployed) return epoch({});
    // A rejected hash is not kept: the next call computes it again.
    const key = `epoch\u0000${databaseUrl}`;
    const pending = derivedOf(deployed, key, () => epoch(deployed.manifest));
    return pending.catch((error) => { deployed.derived.delete(key); throw error; });
  }

  async tenantSessionForAccount(projectId: string, tenantId: string, accountId: string) {
    const session = await resolveActionSession(this.operatorCtx(), projectId, tenantId, accountId);
    return actionSession({ ...session, anonymous: session.identity.account.id === "" } as TenantSession);
  }
  async projectSecrets(projectId: string, names: readonly string[]): Promise<Record<string, string>> {
    return Object.fromEntries(this.sql.all<{ name: string; value: string }>(
      "SELECT name,value FROM gonvex_project_env WHERE project_id=$1 AND name IN (SELECT value FROM json_each($2))", projectId, JSON.stringify(names),
    ).map((row) => [row.name, row.value]));
  }

}
