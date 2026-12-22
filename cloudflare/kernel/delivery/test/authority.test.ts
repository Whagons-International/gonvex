import { describe, expect, it } from "vitest";
import { AuthorityAdmission, DeliveryAdmissionError, authorityPressure, TENANT_AUTHORITY_COUNT } from "../authority";
import { MAX_RETIRED_FENCES, ReplicaDeliveryEngine, type DeliveryOutlet } from "../engine";
import type { SocketView, TenantSession } from "../../session/ports";
import type { ReplicaModule } from "../definition";
import type { StorageSession } from "../../storage/index";

function mockSession(id: string, pad = 2048): TenantSession {
  return {
    identity: {
      projectId: "p",
      account: { id: `acct-${id}`, email: `${id}@example.test`, emailVerified: true, name: `User ${id}`, avatarUrl: "", provider: "password" },
    },
    route: { projectId: "p", tenantId: "t-auth", databaseUrl: "do://tenant/t-auth" },
    member: {
      id: `mem-${id}`,
      accountId: `acct-${id}`,
      status: "active",
      displayName: `User ${id}`,
      avatarUrl: "",
      role: "member",
      permissions: { note: "x".repeat(pad) },
      membershipRevision: 1,
    },
    admissionRevision: 1,
    delegation: null,
    developerSession: null,
    anonymous: false,
  };
}

function mockSocket(id: string, epoch = 1, pad = 2048): SocketView {
  const tenant = mockSession(id, pad);
  return {
    connectionId: id,
    host: "gw-0",
    tenant,
    connection: { projectId: "p", identity: tenant.identity, tenant, impersonationId: "", authToken: "" },
    negotiated: { snapshotPages: false, noOldValues: false, fieldPatches: false, batchFrames: false, nativeRows: false, setDigest: false, telemetryBatch: false, presence: false },
    publicTransport: false,
    replica: { scope: "scope-v1", visibilityScope: "vis-v1" },
    subscriptionEpoch: epoch,
  };
}

function mockEngine(options: { serial?: <T>(fn: () => Promise<T>) => Promise<T>; liveClear?: (id: string) => void } = {}) {
  let tail: Promise<unknown> = Promise.resolve();
  const serial = options.serial ?? (<T>(fn: () => Promise<T>): Promise<T> => {
    const next = tail.then(fn, fn);
    tail = next.then(() => {}, () => {});
    return next;
  });
  const outlet: DeliveryOutlet = {
    send: async () => ({ v: 1, sockets: 0 }),
    queued: () => 0,
    discard: () => {},
    idle: async () => {},
    hosts: async () => [],
  };
  const live = options.liveClear
    ? ({
        clear: options.liveClear,
        unsubscribe: () => {},
        subscriptionIds: () => [],
        computedRevisions: () => [],
        epochs: () => [],
        applyFeedSnapshot: () => new Map(),
      } as unknown as NonNullable<ConstructorParameters<typeof ReplicaDeliveryEngine>[0]["live"]>)
    : undefined;
  const engine = new ReplicaDeliveryEngine({
    tenantId: "t-auth",
    serial,
    read: async <T>(body: (db: StorageSession) => T) => body({} as StorageSession),
    module: () => ({ functions: new Map(), visibility: new Map() }) as unknown as ReplicaModule,
    outlet,
    live,
  });
  engine.start({ epoch: "e1", revision: 1 });
  return engine;
}

describe("0065/0069 AuthorityAdmission and terminal release", () => {
  it("bounds historical UNKNOWN authority without eviction, and keeps existing owners working", () => {
    const admission = new AuthorityAdmission();
    const before = authorityPressure();
    for (let n = 0; n < TENANT_AUTHORITY_COUNT; n++) admission.set(`physical-${n}`, 600);
    expect(() => admission.set("new-physical", 600)).toThrow("tenant subscription authority admission exhausted");
    expect(() => admission.set("physical-0", 600)).not.toThrow();
    // A reset/reduction never frees an uncertain old owner or its peak copies.
    admission.set("physical-0", 512);
    expect(authorityPressure().count - before.count).toBe(TENANT_AUTHORITY_COUNT);
    expect(authorityPressure().bytes - before.bytes).toBe(TENANT_AUTHORITY_COUNT * 600);
    // Clean up this test instance's charges so subsequent tests observe a clean isolate baseline.
    for (let n = 0; n < TENANT_AUTHORITY_COUNT; n++) expect(admission.release(`physical-${n}`)).toBe(true);
    expect(admission.stats()).toEqual({ count: 0, bytes: 0 });
    expect(authorityPressure()).toEqual(before);
  });

  it("releases confirmed-terminal charges back to baseline across >5,000 sequential cycles without leaking", () => {
    const admission = new AuthorityAdmission();
    const before = authorityPressure();
    for (let n = 0; n < 6_000; n++) {
      const id = `seq-${n}`;
      admission.set(id, 24_000);
      expect(admission.stats()).toEqual({ count: 1, bytes: 24_000 });
      expect(admission.release(id)).toBe(true);
      expect(admission.release(id)).toBe(false);
    }
    expect(admission.stats()).toEqual({ count: 0, bytes: 0 });
    expect(authorityPressure()).toEqual(before);
  });

  it("allows >5,000 sequential engine observe + release cycles without DeliveryAdmissionError and bounds retired fences", async () => {
    const before = authorityPressure();
    const engine = mockEngine();
    const total = MAX_RETIRED_FENCES + 500; // > 8,692 (>5,000 AND exercises FIFO cap on retired fences)
    for (let i = 0; i < total; i++) {
      const id = `conn-${i}`;
      expect(engine.observe(mockSocket(id, 1, 2048), false)).toBe(true);
      const outcome = await engine.release(id, 2);
      expect(outcome).toEqual({ v: 1, status: "retired" });
    }
    expect(engine.authorityStats()).toEqual({ count: 0, bytes: 0, epochs: 0, retired: MAX_RETIRED_FENCES });
    expect(authorityPressure()).toEqual(before);
  });

  it("rejects late/reordered old-epoch observe, dispatch, querySubscribe, queryUnsubscribe, and reset after release without resurrecting authority", async () => {
    const before = authorityPressure();
    const engine = mockEngine();
    const view = mockSocket("late-conn", 1, 1024);
    expect(engine.observe(view, false)).toBe(true);
    expect(engine.authorityStats().count).toBe(1);
    expect(await engine.release("late-conn", 2)).toEqual({ v: 1, status: "retired" });
    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0, retired: 1 });

    // Late old-epoch observe/dispatch/querySubscribe/queryUnsubscribe/reset all reject cleanly without charging authority.
    expect(engine.observe(view, false)).toBe(false);
    expect(engine.observe(mockSocket("late-conn", 2, 1024), false)).toBe(false);
    expect(engine.dispatch(view, { type: "replica.open", id: "r1", path: "items.all", args: {}, keys: [], hashes: {}, fullIntegrity: false })).toEqual([]);
    let ranSnapshot = false;
    await expect(engine.querySubscribe(view, () => { ranSnapshot = true; return "{}"; })).rejects.toThrow("stale tenant subscription scope");
    expect(ranSnapshot).toBe(false);
    expect(engine.queryUnsubscribe(view, "q1")).toBe(false);
    engine.reset("late-conn", 1);
    engine.reset("late-conn", 2);

    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0, retired: 1 });
    expect(authorityPressure()).toEqual(before);
  });

  it("ignores stale release and keeps newer active state, while duplicate release is idempotent", async () => {
    const cleared: string[] = [];
    const engine = mockEngine({ liveClear: (id) => cleared.push(id) });
    const v2 = mockSocket("dup-conn", 2, 1024);
    expect(engine.observe(v2, false)).toBe(true);
    const beforeBytes = engine.authorityStats().bytes;
    expect(beforeBytes).toBeGreaterThan(0);

    // Stale release at epoch 1 must not drop active epoch 2 connection or clear live queries.
    expect(await engine.release("dup-conn", 1)).toEqual({ v: 1, status: "stale" });
    expect(engine.authorityStats()).toMatchObject({ count: 1, bytes: beforeBytes, epochs: 1, retired: 0 });
    expect(cleared).toEqual([]);
    expect(engine.observe(v2, false)).toBe(true);

    // Valid terminal release at epoch 3 frees everything; duplicate release is idempotent.
    expect(await engine.release("dup-conn", 3)).toEqual({ v: 1, status: "retired" });
    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0, retired: 1 });
    expect(await engine.release("dup-conn", 3)).toEqual({ v: 1, status: "retired" });
    expect(await engine.release("dup-conn", 2)).toEqual({ v: 1, status: "retired" });
    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0, retired: 1 });
  });

  it("serializes authority release behind in-flight tenant serial work and does not free early", async () => {
    let releaseGate!: () => void;
    const gate = new Promise<void>((resolve) => { releaseGate = resolve; });
    let tail: Promise<unknown> = Promise.resolve();
    const serial = <T>(fn: () => Promise<T>): Promise<T> => {
      const next = tail.then(fn, fn);
      tail = next.then(() => {}, () => {});
      return next;
    };
    const engine = mockEngine({ serial });
    const view = mockSocket("inflight-conn", 1, 1024);
    expect(engine.observe(view, false)).toBe(true);

    // Hold the serial queue with an in-flight task.
    let inFlightStarted = false;
    const inFlight = serial(async () => {
      inFlightStarted = true;
      await gate;
    });
    // Start a queued querySubscribe behind the held task, then trigger terminal release.
    let queuedRan = false;
    const queuedQuery = engine.querySubscribe(view, () => { queuedRan = true; return "{}"; });
    await Promise.resolve();
    expect(inFlightStarted).toBe(true);

    let releaseDone = false;
    const releasing = engine.release("inflight-conn", 2).then((res) => { releaseDone = true; return res; });
    await Promise.resolve();

    // While serial work is still in flight, authority MUST remain charged and release MUST NOT have settled.
    expect(releaseDone).toBe(false);
    expect(engine.authorityStats().count).toBe(1);

    // Release the held serial work: queued old-epoch query rejects before running snapshot, then release completes.
    releaseGate();
    await inFlight;
    await expect(queuedQuery).rejects.toThrow("stale tenant subscription scope");
    expect(queuedRan).toBe(false);
    expect(await releasing).toEqual({ v: 1, status: "retired" });
    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0, retired: 1 });
  });

  it("keeps unclosed and non-terminal reset (UNKNOWN) connections charged without evicting active owners", async () => {
    const engine = mockEngine();
    const heldIds: string[] = [];
    // Fill TENANT_BYTES (~16 MiB) with ~20 KB sessions; each connection takes ~18-24 KB.
    let exhausted = false;
    for (let i = 0; i < TENANT_AUTHORITY_COUNT + 10; i++) {
      const id = `unknown-${i}`;
      try {
        engine.observe(mockSocket(id, 1, 2048), false);
        heldIds.push(id);
        // Half remain active; half are non-terminal reset (UNKNOWN) -> neither releases authority.
        if (i % 2 === 1) engine.reset(id, 2);
      } catch (error) {
        expect(error).toBeInstanceOf(DeliveryAdmissionError);
        exhausted = true;
        break;
      }
    }
    expect(exhausted).toBe(true);
    expect(heldIds.length).toBeGreaterThan(100);
    // Existing active owner (index 0) continues working at the ceiling.
    expect(engine.observe(mockSocket(heldIds[0]!, 1, 2048), false)).toBe(true);

    // Clean up for isolate hygiene.
    for (const id of heldIds) await engine.release(id, 3);
    expect(engine.authorityStats()).toMatchObject({ count: 0, bytes: 0, epochs: 0 });
  });
});
