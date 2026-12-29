import { describe, expect, it } from "vitest";
import { Session } from "../session";
import { LIMITS } from "../protocol";
import type { Ports, SocketView, TenantRoute, TenantSession } from "../ports";
import { ReplicaDeliveryEngine, type DeliveryOutlet } from "../../delivery/engine";
import { authorityPressure } from "../../delivery/authority";
import { staleScopeError } from "../../delivery/protocol";
import type { ReplicaModule } from "../../delivery/definition";
import type { StorageSession } from "../../storage/index";
import { missingMethod } from "../../assembly/gateway";

function tenantSession(name: string, tenantId = "t-main", pad = 2048): TenantSession {
  return {
    identity: { projectId: "p", account: { id: name, email: `${name}@example.test`, emailVerified: true, name, avatarUrl: "", provider: "password" } },
    route: { projectId: "p", tenantId, databaseUrl: `do://tenant/${tenantId}` },
    member: {
      id: `m-${name}`,
      accountId: name,
      status: "active",
      displayName: name,
      avatarUrl: "",
      role: "member",
      permissions: { pad: "x".repeat(pad) },
      membershipRevision: 1,
    },
    admissionRevision: 1,
    delegation: null,
    developerSession: null,
    anonymous: false,
  };
}

function createEngine(tenantId: string) {
  let tail: Promise<unknown> = Promise.resolve();
  const outlet: DeliveryOutlet = {
    send: async () => ({ v: 1, sockets: 0 }),
    queued: () => 0,
    discard: () => {},
    idle: async () => {},
    hosts: async () => [],
  };
  const engine = new ReplicaDeliveryEngine({
    tenantId,
    serial: <T>(fn: () => Promise<T>): Promise<T> => {
      const next = tail.then(fn, fn);
      tail = next.then(() => {}, () => {});
      return next;
    },
    read: async <T>(body: (db: StorageSession) => T) => body({} as StorageSession),
    module: () => ({ functions: new Map(), visibility: new Map() }) as unknown as ReplicaModule,
    outlet,
  });
  engine.start({ epoch: "e1", revision: 1 });
  return engine;
}

function makePorts(options: {
  engines: Map<string, ReplicaDeliveryEngine>;
  dispatchOverride?: (socket: SocketView, frame: unknown, base: () => Promise<string[]>) => Promise<string[]>;
  onReset?: (route: TenantRoute, connectionId: string, epoch: number) => void;
  onRelease?: (route: TenantRoute, connectionId: string, epoch: number) => void;
  omitRelease?: boolean;
}): Ports {
  return {
    control: {
      project: async () => ({ ok: true, value: null }),
      loadSessionIdentity: async (name) => ({ ok: true, value: tenantSession(name).identity }),
      authenticateSession: async (name, _project, id) => ({ ok: true, value: tenantSession(name, id ?? "t-main") }),
      authenticateImpersonation: async () => ({ ok: false, kind: "InvalidSession", message: "invalid" }),
      resolvePublicTenant: async () => ({ ok: false, kind: "Other", message: "disabled" }),
      revalidate: async (items) => items.map(() => true),
      dispatch: async () => [],
    },
    modules: {
      module: async () => ({ artifactHash: "v1", clientContract: null }),
      epoch: async () => "db-epoch",
    },
    tenants: {
      dispatch: async (socket, frame) => {
        const base = async () => {
          const eng = options.engines.get(socket.tenant!.route.tenantId)!;
          if (!eng.observe(socket, false)) throw staleScopeError();
          if (frame.type === "query.call") return [JSON.stringify({ type: "query.result", id: frame.id, path: frame.path, result: null })];
          return [];
        };
        return options.dispatchOverride ? options.dispatchOverride(socket, frame, base) : base();
      },
      connectionReset: async (route, connectionId, epoch) => {
        options.onReset?.(route, connectionId, epoch);
        options.engines.get(route.tenantId)?.reset(connectionId, epoch);
      },
      ...(options.omitRelease
        ? {}
        : {
            connectionRelease: async (route, connectionId, epoch) => {
              options.onRelease?.(route, connectionId, epoch);
              await options.engines.get(route.tenantId)?.release(connectionId, epoch);
            },
          }),
    },
  };
}

describe("0065/0069 Session terminal connection release", () => {
  it("runs >5,000 sequential Session open -> auth -> query -> clean close cycles without exhausting authority", async () => {
    const before = authorityPressure();
    const engine = createEngine("t-main");
    const engines = new Map([["t-main", engine]]);
    const ports = makePorts({ engines });

    for (let i = 0; i < 5_200; i++) {
      const waitUntilWork: Array<Promise<unknown>> = [];
      const session = Session.open({
        ports,
        host: "gw-0",
        connectionId: `ws-${i}`,
        publicTransport: false,
        ready: { runtimeVersion: "test", presence: false },
        sink: { send: () => {}, close: () => {} },
        hooks: { waitUntil: (p) => waitUntilWork.push(p) },
      });
      await session.receive(JSON.stringify({ type: "auth", id: "a1", project: "p", tenant: "t-main", token: `u-${i % 10}` }));
      await session.receive(JSON.stringify({ type: "query.call", id: "q1", path: "items.list", args: {} }));
      if (i % 5 === 0) {
        session.close({ code: 1000, reason: "server close" });
        await Promise.all(waitUntilWork);
      } else {
        await session.closedByPeer();
        await Promise.all(waitUntilWork);
      }
    }

    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
    expect(authorityPressure()).toEqual(before);
  });

  it("uses connectionReset mid-socket (re-auth / tenant switch) and connectionRelease for all touched tenants on terminal close", async () => {
    const engA = createEngine("t-a");
    const engB = createEngine("t-b");
    const engines = new Map([["t-a", engA], ["t-b", engB]]);
    const events: string[] = [];
    const waitUntilWork: Array<Promise<unknown>> = [];
    const ports = makePorts({
      engines,
      onReset: (route, id, epoch) => events.push(`reset:${route.tenantId}:${id}:${epoch}`),
      onRelease: (route, id, epoch) => events.push(`release:${route.tenantId}:${id}:${epoch}`),
    });

    const session = Session.open({
      ports,
      host: "gw-0",
      connectionId: "switch-ws",
      publicTransport: false,
      ready: { runtimeVersion: "test", presence: false },
      sink: { send: () => {}, close: () => {} },
      hooks: { waitUntil: (p) => waitUntilWork.push(p) },
    });

    await session.receive(JSON.stringify({ type: "auth", id: "a1", project: "p", tenant: "t-a", token: "alice" }));
    await session.receive(JSON.stringify({ type: "query.call", id: "q1", path: "items.list", args: {} }));
    expect(engA.authorityStats().count).toBe(1);

    // Mid-socket switch to t-b: MUST send connectionReset (NOT release) to t-a.
    await session.receive(JSON.stringify({ type: "auth", id: "a2", project: "p", tenant: "t-b", token: "alice" }));
    await Promise.all(waitUntilWork.splice(0));
    expect(events).toEqual(["reset:t-a:switch-ws:2"]);
    expect(engA.authorityStats().count).toBe(1); // still charged while physical socket lives

    await session.receive(JSON.stringify({ type: "query.call", id: "q2", path: "items.list", args: {} }));
    expect(engB.authorityStats().count).toBe(1);

    // Final clean close: releases BOTH t-a and t-b.
    await session.closedByPeer();
    await Promise.all(waitUntilWork.splice(0));
    expect(events).toContain("release:t-a:switch-ws:3");
    expect(events).toContain("release:t-b:switch-ws:3");
    expect(engA.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
    expect(engB.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
  });

  it("defers terminal connectionRelease behind an in-flight RPC and releases only if it resolves cleanly", async () => {
    const engine = createEngine("t-main");
    const engines = new Map([["t-main", engine]]);
    const events: string[] = [];
    const waitUntilWork: Array<Promise<unknown>> = [];
    let finishRpc!: () => void;
    const held = new Promise<void>((resolve) => { finishRpc = resolve; });
    const ports = makePorts({
      engines,
      dispatchOverride: async (_socket, _frame, base) => {
        const res = await base();
        await held;
        return res;
      },
      onReset: (_r, id, epoch) => events.push(`reset:${id}:${epoch}`),
      onRelease: (_r, id, epoch) => events.push(`release:${id}:${epoch}`),
    });

    const session = Session.open({
      ports,
      host: "gw-0",
      connectionId: "inflight-ws",
      publicTransport: false,
      ready: { runtimeVersion: "test", presence: false },
      sink: { send: () => {}, close: () => {} },
      hooks: { waitUntil: (p) => waitUntilWork.push(p) },
    });

    await session.receive(JSON.stringify({ type: "auth", id: "a1", project: "p", tenant: "t-main", token: "alice" }));
    const inFlightCall = session.receive(JSON.stringify({ type: "query.call", id: "q1", path: "items.list", args: {} }));
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(engine.authorityStats().count).toBe(1);

    // Peer closes while RPC is still in flight: connectionReset fires immediately, connectionRelease waits.
    await session.closedByPeer();
    expect(events).toEqual(["reset:inflight-ws:2"]);
    expect(engine.authorityStats().count).toBe(1);

    // In-flight RPC resolves cleanly -> deferred connectionRelease fires and frees authority.
    finishRpc();
    await inFlightCall;
    await Promise.all(waitUntilWork);
    expect(events).toEqual(["reset:inflight-ws:2", "release:inflight-ws:2"]);
    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
  });

  it("releases sockets that close before the tenant has read their request", async () => {
    const engine = createEngine("t-main");
    const waitUntilWork: Array<Promise<unknown>> = [];
    const deliver: Array<() => void> = [];
    const ports = makePorts({
      engines: new Map([["t-main", engine]]),
      dispatchOverride: async (_socket, frame, base) => {
        // The second request reaches the tenant only after the close has reset the connection.
        if ((frame as { id?: string }).id === "late") await new Promise<void>((resolve) => { deliver.push(resolve); });
        return base();
      },
    });
    for (let i = 0; i < 3; i++) {
      const session = Session.open({
        ports, host: "gw-0", connectionId: `reload-${i}`, publicTransport: false,
        ready: { runtimeVersion: "test", presence: false },
        sink: { send: () => {}, close: () => {} },
        hooks: { waitUntil: (p) => waitUntilWork.push(p) },
      });
      await session.receive(JSON.stringify({ type: "auth", id: "a1", project: "p", tenant: "t-main", token: "alice" }));
      await session.receive(JSON.stringify({ type: "query.call", id: "first", path: "items.list", args: {} }));
      const late = session.receive(JSON.stringify({ type: "query.call", id: "late", path: "items.list", args: {} }));
      while (!deliver.length) await Promise.resolve();
      await session.closedByPeer();
      for (const go of deliver.splice(0)) go();
      await late;
      await Promise.all(waitUntilWork.splice(0));
      expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
    }
  });

  it("NEVER releases authority when a tenant RPC rejects/fails or the session stalls (stays UNKNOWN)", async () => {
    const engine = createEngine("t-main");
    const engines = new Map([["t-main", engine]]);
    const events: string[] = [];
    const waitUntilWork: Array<Promise<unknown>> = [];
    let failMode: "none" | "reject" | "hang" = "none";

    const ports = makePorts({
      engines,
      dispatchOverride: async (_socket, _frame, base) => {
        await base();
        if (failMode === "reject") throw new Error("network timeout");
        if (failMode === "hang") return new Promise<string[]>(() => {});
        return [];
      },
      onReset: (_r, id, epoch) => events.push(`reset:${id}:${epoch}`),
      onRelease: (_r, id, epoch) => events.push(`release:${id}:${epoch}`),
    });

    // 1. Failing / rejecting tenant RPC -> close(CLOSE.failed) -> UNKNOWN (reset only, NO release).
    const s1 = Session.open({
      ports, host: "gw-0", connectionId: "failed-rpc", publicTransport: false,
      ready: { runtimeVersion: "test", presence: false },
      sink: { send: () => {}, close: () => {} },
      hooks: { waitUntil: (p) => waitUntilWork.push(p) },
    });
    await s1.receive(JSON.stringify({ type: "auth", id: "a1", project: "p", tenant: "t-main", token: "alice" }));
    failMode = "reject";
    await s1.receive(JSON.stringify({ type: "query.call", id: "q1", path: "items.list", args: {} }));
    await Promise.all(waitUntilWork.splice(0));
    expect(s1.closed).toBe(true);
    expect(events).toEqual(["reset:failed-rpc:2"]);
    expect(engine.authorityStats().count).toBe(1);

    // 2. Stalled tenant RPC -> checkStall -> UNKNOWN (reset only, NO release).
    let clock = 1_000;
    const s2 = Session.open({
      ports, host: "gw-0", connectionId: "stalled-rpc", publicTransport: false,
      ready: { runtimeVersion: "test", presence: false },
      sink: { send: () => {}, close: () => {} },
      now: () => clock,
      timers: { later: () => () => {} },
      hooks: { waitUntil: (p) => waitUntilWork.push(p) },
    });
    await s2.receive(JSON.stringify({ type: "auth", id: "a1", project: "p", tenant: "t-main", token: "bob" }));
    failMode = "hang";
    const hung = s2.receive(JSON.stringify({ type: "query.call", id: "q1", path: "items.list", args: {} }));
    for (let i = 0; i < 10; i++) await Promise.resolve();
    clock += LIMITS.stallMs;
    expect(s2.checkStall(clock)).toBe(true);
    await hung;
    await Promise.all(waitUntilWork.splice(0));
    expect(events).toEqual(["reset:failed-rpc:2", "reset:stalled-rpc:2"]);
    expect(engine.authorityStats().count).toBe(2);

    // Clean up for isolate hygiene.
    await engine.release("failed-rpc", 3);
    await engine.release("stalled-rpc", 3);
    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
  });

  it("releases clean restored hibernation sessions on close, and preserves UNKNOWN across restore", async () => {
    const engine = createEngine("t-main");
    const engines = new Map([["t-main", engine]]);
    const events: string[] = [];
    const ports = makePorts({
      engines,
      onReset: (_r, id, epoch) => events.push(`reset:${id}:${epoch}`),
      onRelease: (_r, id, epoch) => events.push(`release:${id}:${epoch}`),
    });

    // Clean session restored from hibernation attachment -> closedByPeer releases authority.
    const clean = Session.open({
      ports, host: "gw-0", connectionId: "hib-clean", publicTransport: false,
      ready: { runtimeVersion: "test", presence: false },
      sink: { send: () => {}, close: () => {} },
    });
    await clean.receive(JSON.stringify({ type: "auth", id: "a1", project: "p", tenant: "t-main", token: "alice" }));
    await clean.receive(JSON.stringify({ type: "query.call", id: "q1", path: "items.list", args: {} }));
    expect(engine.authorityStats().count).toBe(1);

    const restoredClean = Session.restore(structuredClone(clean.record), {
      ports, host: "gw-0", ready: { runtimeVersion: "test", presence: false },
      sink: { send: () => {}, close: () => {} },
    });
    await restoredClean.closedByPeer();
    expect(events).toEqual(["release:hib-clean:2"]);
    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });

    // Restored session with ambiguousTenants -> closedByPeer falls back to connectionReset only.
    const ambigRecord = structuredClone(clean.record);
    ambigRecord.connectionId = "hib-ambig";
    ambigRecord.ambiguousTenants = ["t-main"];
    engine.observe({
      connectionId: "hib-ambig", host: "gw-0", tenant: ambigRecord.tenant, connection: ambigRecord.connection,
      negotiated: ambigRecord.negotiated, publicTransport: false, subscriptionEpoch: 1,
    }, false);
    const restoredAmbig = Session.restore(ambigRecord, {
      ports, host: "gw-0", ready: { runtimeVersion: "test", presence: false },
      sink: { send: () => {}, close: () => {} },
    });
    await restoredAmbig.closedByPeer();
    expect(events).toEqual(["release:hib-clean:2", "reset:hib-ambig:2"]);
    expect(engine.authorityStats().count).toBe(1);

    await engine.release("hib-ambig", 3);
    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
  });

  it("degrades safely under rollout skew when an older Tenant DO does not implement connectionRelease", async () => {
    const called: string[] = [];
    const oldTenantStub = {
      connectionRelease: async () => { throw new Error('The Durable Object does not implement the method "connectionRelease".'); },
      connectionReset: async (id: string, epoch: number) => { called.push(`reset:${id}:${epoch}`); },
    };
    const connectionRelease = async (id: string, epoch: number) => {
      try {
        await oldTenantStub.connectionRelease();
      } catch (error) {
        if (!missingMethod(error, "connectionRelease")) throw error;
        await oldTenantStub.connectionReset(id, epoch);
      }
    };
    await connectionRelease("skew-ws", 2);
    expect(called).toEqual(["reset:skew-ws:2"]);

    // Non-missing-method errors must NOT be swallowed or treated as skew fallback.
    const brokenStub = {
      connectionRelease: async () => { throw new Error("network disconnected"); },
      connectionReset: async () => { called.push("must-not-run"); },
    };
    await expect((async () => {
      try {
        await brokenStub.connectionRelease();
      } catch (error) {
        if (!missingMethod(error, "connectionRelease")) throw error;
        await brokenStub.connectionReset();
      }
    })()).rejects.toThrow("network disconnected");
    expect(called).toEqual(["reset:skew-ws:2"]);
  });
});
