// Real workerd DO + SQLite + WebSocket integration tests for 0065/0069
// AuthorityAdmission terminal release, quiescence, late-RPC fencing, and zero-SQL release cost.
import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import { buildReleasePlan, migrationsFromFiles } from "../../migrate";
import { R2PlanStore } from "../../migrate/plan";
import { manifest, files } from "./catalog";
import { plans, type CompositionTenant } from "./worker";
import { serviceSession } from "../../principals/grant";
import type { SocketView } from "../../session/ports";
import type { AssemblyTenant } from "../tenant";
import type { TestControl, TestGateway } from "./stable-worker";
import type { TestRuntimeCatalog } from "./runtime-worker";
import type { TestActionCatalog } from "./action-catalog-worker";
import { TENANT_AUTHORITY_COUNT } from "../../delivery/authority";

const bindings = env as unknown as {
  TENANT: DurableObjectNamespace;
  PUB_CONTROL: DurableObjectNamespace<TestControl>;
  PUB_TENANT: DurableObjectNamespace<AssemblyTenant>;
  PUB_GATEWAY: DurableObjectNamespace<TestGateway>;
  RELEASES: R2Bucket;
  RUNTIME_CATALOG: TestRuntimeCatalog;
  ACTIONS_CATALOG: TestActionCatalog;
};

const interactiveManifest = {
  ...manifest,
  functions: {
    ...manifest.functions,
    "probe.openWrite": { kind: "reducer", handler: "write", args: { kind: "any" }, result: { kind: "any" } },
  },
};

async function withCompositionTenant(run: (tenant: CompositionTenant, state: DurableObjectState) => Promise<void>) {
  const stub = bindings.TENANT.getByName(`auth-rel-${crypto.randomUUID()}`);
  await runInDurableObject(stub, async (object, state) => {
    const tenant = object as CompositionTenant;
    const release = await buildReleasePlan(await migrationsFromFiles(files));
    plans.add(release);
    await tenant.activate("p", interactiveManifest, release.id);
    await (tenant as unknown as { setupScheduled(): Promise<void> }).setupScheduled();
    await run(tenant, state);
  });
}

function makeView(tenantId: string, connectionId: string, epoch = 1, padBytes = 2500): SocketView {
  const session = serviceSession({
    principalId: `user-${connectionId}`,
    route: { projectId: "p", tenantId, databaseUrl: `do://tenant/${tenantId}` },
    functions: [],
    maxDelegationSeconds: 0,
  });
  session.member.permissions = { pad: "x".repeat(padBytes) };
  return {
    connectionId,
    host: "gw-0",
    tenant: session,
    connection: { projectId: "p", identity: session.identity, tenant: session, impersonationId: "", authToken: "" },
    subscriptionEpoch: epoch,
    publicTransport: false,
    negotiated: {
      snapshotPages: false, noOldValues: false, fieldPatches: false, batchFrames: false,
      nativeRows: false, setDigest: false, telemetryBatch: false, presence: false,
    },
  };
}

describe("0065/0069 real workerd terminal authority release", () => {
  it("handles >5,000 sequential connection lifecycles on one AssemblyTenant DO without DeliveryAdmissionError and 0 SQL rows on release", async () => {
    await withCompositionTenant(async (tenant, state) => {
      const tenantId = state.id.name!;
      // 5,200 connections x ~22 KB estimated charge = >110 MiB cumulative (>> 16 MiB TENANT_BYTES & > 4096 TENANT_AUTHORITY_COUNT).
      let releaseSqlStatements = 0;
      let releaseSqlRowsRead = 0;
      let releaseSqlRowsWritten = 0;
      const origExec = state.storage.sql.exec.bind(state.storage.sql);
      let measuring = false;
      (state.storage.sql as unknown as { exec: typeof state.storage.sql.exec }).exec = ((query: string, ...args: unknown[]) => {
        const cursor = origExec(query, ...args);
        if (measuring) {
          releaseSqlStatements += 1;
          releaseSqlRowsRead += cursor.rowsRead;
          releaseSqlRowsWritten += cursor.rowsWritten;
        }
        return cursor;
      }) as typeof state.storage.sql.exec;
      try {
        for (let i = 0; i < 5_200; i++) {
          const id = `seq-conn-${i}`;
          const view = makeView(tenantId, id, 1, 2500);
          // Touch tenant dispatch (observe + authority charge).
          const replies = await tenant.dispatch(view, { type: "query.unsubscribe", id: "none" });
          expect(replies).toEqual([]);
          measuring = true;
          const res = await tenant.connectionRelease(id, 2);
          measuring = false;
          expect(res).toEqual({ v: 1, status: "retired" });
        }
      } finally {
        (state.storage.sql as unknown as { exec: typeof state.storage.sql.exec }).exec = origExec;
      }
      expect(releaseSqlStatements).toBe(0);
      expect(releaseSqlRowsRead).toBe(0);
      expect(releaseSqlRowsWritten).toBe(0);
      const stats = await tenant.authorityStats();
      expect(stats).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
      expect(stats.retired).toBe(5_200);
    });
  });

  it("rejects late old-epoch RPCs after connectionRelease before module invocation and never resurrects authority", async () => {
    await withCompositionTenant(async (tenant, state) => {
      const tenantId = state.id.name!;
      const id = "fenced-conn";
      const v1 = makeView(tenantId, id, 1, 1024);

      // Initial write succeeds.
      const ok = await tenant.dispatch(v1, { type: "reducer.call", id: "w1", path: "probe.openWrite", args: { id: "row-1" } });
      expect(JSON.parse(ok[0]!)).toMatchObject({ type: "reducer.result", id: "w1" });
      expect((await tenant.authorityStats()).count).toBe(1);

      // Terminal release retires the connection and frees authority.
      expect(await tenant.connectionRelease(id, 2)).toEqual({ v: 1, status: "retired" });
      expect(await tenant.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0, retired: 1 });

      // Late reordered RPCs at epoch 1 or 2 are rejected BEFORE module invocation (no new board row written, no authority charge).
      await expect(tenant.dispatch(v1, { type: "reducer.call", id: "w2", path: "probe.openWrite", args: { id: "row-must-not-exist" } }))
        .rejects.toThrow("stale tenant subscription scope");
      await expect(tenant.dispatch(makeView(tenantId, id, 2, 1024), { type: "query.call", id: "q1", path: "probe.read", args: {} }))
        .rejects.toThrow("stale tenant subscription scope");
      // Late reordered connectionReset at old epoch cannot resurrect authority or epochs.
      await tenant.connectionReset(id, 1);
      await tenant.connectionReset(id, 2);

      expect(state.storage.sql.exec("SELECT count(*) n FROM board WHERE id='row-must-not-exist'").one().n).toBe(0);
      expect(await tenant.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0, retired: 1 });
    });
  });

  it("keeps unclosed/UNKNOWN connections bounded without evicting active owners, and ignores stale/duplicate releases", async () => {
    await withCompositionTenant(async (tenant, state) => {
      const tenantId = state.id.name!;
      // Stale release does not delete a newer active epoch.
      const activeId = "active-owner";
      const activeView = makeView(tenantId, activeId, 3, 1024);
      await tenant.dispatch(activeView, { type: "query.unsubscribe", id: "none" });
      expect(await tenant.connectionRelease(activeId, 2)).toEqual({ v: 1, status: "stale" });
      expect((await tenant.authorityStats()).count).toBe(1);

      // Fill up to TENANT_BYTES (~16 MiB) with unclosed / reset-only (UNKNOWN) connections.
      const leaked: string[] = [];
      let sawExhausted = false;
      for (let i = 0; i < TENANT_AUTHORITY_COUNT; i++) {
        const id = `leaked-${i}`;
        const replies = await tenant.dispatch(makeView(tenantId, id, 1, 2500), { type: "query.call", id: `q-${i}`, path: "probe.noop", args: {} });
        const parsed = JSON.parse(replies[0]!);
        if (parsed.type === "query.error" && String(parsed.error).includes("authority admission exhausted")) {
          sawExhausted = true;
          break;
        }
        leaked.push(id);
        // Simulate UNKNOWN non-terminal reset on every second connection (must stay charged!).
        if (i % 2 === 1) await tenant.connectionReset(id, 2);
      }
      expect(sawExhausted).toBe(true);
      expect(leaked.length).toBeGreaterThan(200);

      // Existing active owner STILL works at the ceiling (never evicted).
      const activeReply = await tenant.dispatch(activeView, { type: "reducer.call", id: "still-live", path: "probe.openWrite", args: { id: "active-row" } });
      expect(JSON.parse(activeReply[0]!)).toMatchObject({ type: "reducer.result", id: "still-live" });

      // Duplicate release is idempotent; releasing leaked connections restores capacity.
      expect(await tenant.connectionRelease(activeId, 4)).toEqual({ v: 1, status: "retired" });
      expect(await tenant.connectionRelease(activeId, 4)).toEqual({ v: 1, status: "retired" });
      for (const id of leaked) await tenant.connectionRelease(id, 3);
      expect(await tenant.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
    });
  });

  it("releases authority end-to-end across real Gateway WebSocket connect -> auth -> reducer/replica -> clean close", async () => {
    const project = "auth-rel-proj";
    const tenantId = `auth-rel-ws-${crypto.randomUUID()}`;
    const control = bindings.PUB_CONTROL.getByName("control");
    const pubManifest = {
      ...manifest,
      functions: {
        "probe.generation": { kind: "reducer", handler: "generation", args: { kind: "any" }, result: { kind: "any" } },
      },
      module: { ...manifest.module, hash: "auth-rel-hash-1", generation: 8 },
    };
    await bindings.ACTIONS_CATALOG.select("catalog-auth-rel");
    await bindings.RUNTIME_CATALOG.install(project, pubManifest, 1, "catalog-auth-rel");
    const plan = await buildReleasePlan(await migrationsFromFiles(files));
    await new R2PlanStore(bindings.RELEASES).write(plan);
    const tenantStub = bindings.PUB_TENANT.getByName(tenantId);
    await tenantStub.activate(project, pubManifest, plan.id);
    await control.devCreateProject({ id: project, name: "Authority release fixture" });
    await control.devSaveManifest(project, pubManifest);
    await control.fixtureTenant(project, tenantId);
    await control.devE2eMember({ projectId: project, tenantId, email: "authrel@fixture.invalid", password: "synthetic-test-password" });

    const gateway = bindings.PUB_GATEWAY.getByName("auth-rel-holder");
    const openSocket = async () => {
      const response = await gateway.fetch(new Request("https://fixture/ws", {
        headers: { upgrade: "websocket", "x-gonvex-connection-id": crypto.randomUUID() },
      }));
      expect(response.status).toBe(101);
      const ws = response.webSocket!;
      const frames: Array<Record<string, unknown>> = [];
      ws.accept();
      ws.addEventListener("message", (event) => { frames.push(JSON.parse(String(event.data))); });
      const next = async (match: (f: Record<string, unknown>) => boolean) => {
        for (let n = 0; n < 200; n++) {
          const idx = frames.findIndex(match);
          if (idx >= 0) return frames.splice(idx, 1)[0]!;
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
        throw new Error("timeout waiting for frame");
      };
      const call = async (frame: Record<string, unknown>) => {
        ws.send(JSON.stringify(frame));
        return next((reply) => reply.id === frame.id);
      };
      await next((f) => f.type === "session.ready");
      return { ws, call };
    };

    // Obtain one session token, then open and cleanly close 25 real WebSockets in sequence.
    const loginSock = await openSocket();
    await loginSock.call({ type: "auth", id: "c-auth", project, controlOnly: true });
    const login = await loginSock.call({
      type: "action.call", id: "login", idempotencyKey: crypto.randomUUID(), scope: "control",
      path: "control.auth.passwordLogin", args: { email: "authrel@fixture.invalid", password: "synthetic-test-password" },
    });
    expect(login.type).toBe("action.result");
    const token = (login.result as { accessToken: string }).accessToken;
    loginSock.ws.close(1000, "done");

    for (let i = 0; i < 25; i++) {
      const sock = await openSocket();
      const auth = await sock.call({ type: "auth", id: `auth-${i}`, project, tenant: tenantId, token });
      expect(auth.type).toBe("auth.result");
      const res = await sock.call({ type: "reducer.call", id: `w-${i}`, path: "probe.generation", args: {} });
      expect(res.type).toBe("reducer.result");
      // While open, authority is charged on the tenant DO.
      expect((await tenantStub.authorityStats()).count).toBe(1);
      // Clean client close triggers webSocketClose -> closedByPeer -> connectionRelease.
      sock.ws.close(1000, "client reload");
      // Wait for async webSocketClose -> connectionRelease round trip.
      for (let wait = 0; wait < 100 && (await tenantStub.authorityStats()).count > 0; wait++) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(await tenantStub.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
    }
    expect((await tenantStub.authorityStats()).retired).toBe(25);
  });
});
