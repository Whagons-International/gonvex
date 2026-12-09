// End-to-end assembly test for Cloudflare DOD #3:
//   - `session.ready.capabilities.replicaBulkBootstrap === 1`
//   - `auth` capability negotiation (`replicaBulkBootstrap: 1` + `replicaPackedPages: 1`)
//   - Strict wire frame decoding of `replica.bootstrap` + public transport cost/error rules
//   - Full `Session` -> `ReplicaDeliveryEngine` -> `LocalOutlet` -> `SocketDelivery` -> `SocketSink`
//     path delivering both JSON and WLP1 binary `F_PAGE` + `F_END` frames in strict order.

import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import { CaptureState, ChangeWake, directSql, installChangeFeed, invokeCaptured } from "../../capture/index";
import { F_END, F_PAGE, decodeFrame, layoutFromCols, splitFrames, type ColumnKind, type PageCol } from "../../codec/index";
import { parseDefinition, type ReplicaModule } from "../../delivery/definition";
import { ReplicaDeliveryEngine } from "../../delivery/engine";
import { LocalOutlet } from "../../delivery/outlet";
import { initialDeliveryOnly, type ReplicaDelivery, type ReplicaReceipt } from "../../delivery/protocol";
import { frameCost, publicAdmissionErrors, publicLimitErrors, runsTenantCode } from "../../public/frames";
import { NOTHING_NEGOTIATED, negotiate, sessionReadyFrame } from "../../session/capabilities";
import { decodeClientFrame } from "../../session/decode";
import type { Ports, SocketView, TenantSession } from "../../session/ports";
import { Session } from "../../session/session";
import { TenantStorage } from "../../storage/index";
import { parsePlan } from "../../visibility/plan";

let seq = 0;

function makeTenantSession(tenantId: string): TenantSession {
  return {
    identity: {
      projectId: "proj-boot",
      account: { id: "acct-1", email: "a@test", emailVerified: true, name: "Alice", avatarUrl: "", provider: "password" },
    },
    route: { projectId: "proj-boot", tenantId, databaseUrl: `sqlite:///${tenantId}.db` },
    member: { id: "m-1", accountId: "acct-1", status: "active", displayName: "Alice", avatarUrl: "", role: "owner", permissions: {}, membershipRevision: 0 },
    admissionRevision: 0,
    delegation: null,
    developerSession: null,
    anonymous: false,
  };
}

describe("DOD #3 assembly: capability negotiation, decoder, and full Session <-> Delivery WLP1 bootstrap", () => {
  it("advertises replicaBulkBootstrap: 1 in session.ready and negotiates opt-in capabilities cleanly", () => {
    const ready = JSON.parse(sessionReadyFrame({ runtimeVersion: "dod3-test", presence: true, packedPages: true }));
    expect(ready.capabilities.replicaBulkBootstrap).toBe(1);
    expect(ready.capabilities.replicaPackedPages).toBe(1);

    // Opt-in client
    const negotiated = negotiate(
      { replicaSnapshotPages: 1, replicaBulkBootstrap: 1, replicaPackedPages: 1 },
      true,
      { packedPages: true },
    );
    expect(negotiated.bulkBootstrap).toBe(true);
    expect(negotiated.packedPages).toBe(true);

    // Legacy client without replicaBulkBootstrap keeps exact legacy Negotiated shape
    const legacy = negotiate({ replicaSnapshotPages: 1 }, false);
    expect(legacy).toEqual({ ...NOTHING_NEGOTIATED, snapshotPages: true });
    expect("bulkBootstrap" in legacy).toBe(false);

    // Decoder accepts `replica.bootstrap` with default args `{}` and enforces required `id` & `opens`
    const ok = decodeClientFrame(JSON.stringify({
      type: "replica.bootstrap",
      id: "boot-1",
      opens: [{ id: "sub-0", path: "items.list" }, { id: "sub-1", path: "notes.list", args: { workspaceId: "w1" } }],
    }));
    expect(ok.ok).toBe(true);
    if (!ok.ok || ok.frame.type !== "replica.bootstrap") throw new Error("expected replica.bootstrap");
    expect(ok.frame.id).toBe("boot-1");
    expect(ok.frame.opens).toHaveLength(2);
    expect(ok.frame.opens[0]!.args).toEqual({});
    expect(ok.frame.opens[1]!.args).toEqual({ workspaceId: "w1" });

    expect(decodeClientFrame('{"type":"replica.bootstrap","opens":[]}').ok).toBe(false);
    expect(decodeClientFrame('{"type":"replica.bootstrap","id":"b"}').ok).toBe(false);

    // Public transport accounting treats `replica.bootstrap` identically to `replica.openMany`.
    expect(frameCost(ok.frame, false)).toBe(2);
    expect(runsTenantCode(ok.frame)).toBe(true);
    expect(publicLimitErrors(ok.frame)).toHaveLength(2);
    expect(publicAdmissionErrors(ok.frame)).toHaveLength(2);
  });

  it("streams 33-collection `replica.bootstrap` over a real Session socket with WLP1 binary frames and initialDeliveryOnly validation", async () => {
    const tenantId = `asm-boot-${++seq}-${Math.random().toString(36).slice(2, 8)}`;
    const stub = (env as unknown as { TENANT: DurableObjectNamespace }).TENANT.getByName(tenantId);

    await runInDurableObject(stub, async (_instance, state) => {
      const sql = directSql(state.storage.sql);
      const tableNames = Array.from({ length: 33 }, (_, i) => `t_${String(i).padStart(2, "0")}`);
      state.storage.transactionSync(() => {
        installChangeFeed(sql);
        sql.run("CREATE TABLE members (id TEXT PRIMARY KEY, account_id TEXT, status TEXT, role TEXT, permissions JSON, membership_revision INTEGER NOT NULL DEFAULT 0)");
        for (const t of tableNames) {
          sql.run(`CREATE TABLE "${t}" (id TEXT PRIMARY KEY, rank INTEGER, title TEXT)`);
          sql.run(`CREATE INDEX "${t}_rank" ON "${t}" (rank)`);
        }
        installChangeFeed(sql);
        sql.run("INSERT INTO members (id, account_id, status, role, permissions) VALUES ('m-1', 'acct-1', 'active', 'owner', '{}')");
      });

      const storage = new TenantStorage(state.storage);
      const capture = { state: new CaptureState(), wake: new ChangeWake() };
      const functions = new Map<string, ReturnType<ReplicaModule["functions"]["get"]> & object>();
      const visibility = new Map<string, ReturnType<typeof parsePlan>>();
      for (const t of tableNames) {
        functions.set(`${t}.list`, {
          path: `${t}.list`,
          kind: "query",
          delivery: "replica",
          replica: parseDefinition({ table: t, key: "id", columns: ["id", "rank", "title"], orderBy: "rank", orderDirection: "asc", mode: "eager", maxRows: 10_000 }),
        });
        visibility.set(t, parsePlan({ table: t, key: "id", sets: {}, where: { operator: "public" } }));
      }
      const mod: ReplicaModule = { projectId: "proj-boot", artifactHash: "art-1", functions, visibility };

      const seed = await invokeCaptured(storage, "reducer", { commandId: "seed-1" }, async (s) => {
        for (const t of tableNames) {
          for (let r = 0; r < 6; r++) s.run(`INSERT INTO "${t}" VALUES ($1, $2, $3)`, [`${t}-${r}`, r, `Item ${r}`]);
        }
      }, capture);
      if (!seed.ok) throw seed.error;

      let sessionRef!: Session;
      const orderedOut: Array<{ kind: "text"; frame: Record<string, unknown> } | { kind: "binary"; bytes: Uint8Array }> = [];
      let initialChecked = 0;

      let queue: Promise<unknown> = Promise.resolve();
      const serial = <R>(fn: () => Promise<R>): Promise<R> => {
        const next = queue.then(fn, fn);
        queue = next.catch(() => undefined);
        return next;
      };

      const deliverToSession = (_host: string, payload: ReplicaDelivery): ReplicaReceipt => {
        if (Object.values(payload.sockets).some((w) => w.initialScope || w.initialCompletions?.length)) {
          expect(initialDeliveryOnly(payload)).toBe(true);
          initialChecked += 1;
        }
        const own = payload.sockets[sessionRef.record.connectionId];
        const statuses = sessionRef.replicaDelivery(payload, own);
        return {
          v: 1,
          sockets: 1,
          ...(own?.initialCompletions?.length ? { initialCompletions: { [sessionRef.record.connectionId]: statuses } } : {}),
        };
      };

      const outlet = new LocalOutlet(deliverToSession, () => ["gw-1"], deliverToSession, deliverToSession);
      const engine = new ReplicaDeliveryEngine({
        tenantId,
        serial,
        read: async (fn) => {
          const r = await storage.invoke("query", async (s) => fn(s));
          if (!r.ok) throw r.error;
          return r.value;
        },
        module: () => mod,
        outlet,
      });

      const tenantSession = makeTenantSession(tenantId);
      const ports: Ports = {
        control: {
          project: async () => ({ ok: true, value: null }),
          loadSessionIdentity: async () => ({ ok: true, value: tenantSession.identity }),
          authenticateSession: async () => ({ ok: true, value: tenantSession }),
          authenticateImpersonation: async () => ({ ok: false, kind: "Other", message: "unused" }),
          resolvePublicTenant: async () => ({ ok: false, kind: "Other", message: "unused" }),
          revalidate: async (items) => items.map(() => true),
          dispatch: async () => [],
        },
        tenants: {
          dispatch: async (socket: SocketView, frame) => engine.dispatch(socket, frame) ?? [],
          connectionReset: async (_route, id, epoch) => engine.reset(id, epoch),
        },
        modules: {
          module: async () => ({ artifactHash: "art-1", clientContract: null }),
          epoch: async () => "e1",
        },
      };

      sessionRef = Session.open({
        connectionId: "conn-wlp1",
        publicTransport: false,
        ports,
        ready: { runtimeVersion: "dod3-asm", presence: true, packedPages: true },
        host: "gw-1",
        sink: {
          send: (text) => orderedOut.push({ kind: "text", frame: JSON.parse(text) as Record<string, unknown> }),
          sendBinary: (bytes) => orderedOut.push({ kind: "binary", bytes: new Uint8Array(bytes) }),
          close: () => {},
        },
      });

      // 1. Verify `session.ready` advertised `replicaBulkBootstrap: 1` + `replicaPackedPages: 1`.
      expect(orderedOut[0]).toMatchObject({
        kind: "text",
        frame: { type: "session.ready", capabilities: { replicaBulkBootstrap: 1, replicaPackedPages: 1 } },
      });

      // 2. Authenticate with both capabilities enabled.
      await sessionRef.receive(JSON.stringify({
        type: "auth",
        id: "auth-1",
        token: "tok",
        project: "proj-boot",
        tenant: tenantId,
        capabilities: { replicaSnapshotPages: 1, replicaBulkBootstrap: 1, replicaPackedPages: 1 },
      }));
      expect(sessionRef.record.negotiated.bulkBootstrap).toBe(true);
      expect(sessionRef.record.negotiated.packedPages).toBe(true);

      // 3. Send 33-collection `replica.bootstrap` over the WebSocket!
      orderedOut.length = 0;
      await sessionRef.receive(JSON.stringify({
        type: "replica.bootstrap",
        id: "boot-e2e",
        opens: tableNames.map((t, i) => ({ id: `sub-${i}`, path: `${t}.list` })),
      }));
      await engine.settled();
      await outlet.idle("gw-1");

      // Single-read cohort proof: 1 slice, 1 clock read, 1 member read across all 33 tables!
      expect(engine.stats.bootstrapSlices).toBe(1);
      expect(engine.stats.bootstrapClockReads).toBe(1);
      expect(engine.stats.bootstrapMemberReads).toBe(1);
      expect(initialChecked).toBe(33);

      // Verify exact strict ordering per table: replica.bootstrapTable -> binary WLP1 -> replica.ready!
      let decodedTables = 0;
      for (let i = 0; i < 33; i++) {
        const hdrEv = orderedOut[i * 3]!;
        const binEv = orderedOut[i * 3 + 1]!;
        const rdyEv = orderedOut[i * 3 + 2]!;
        expect(hdrEv.kind).toBe("text");
        expect(binEv.kind).toBe("binary");
        expect(rdyEv.kind).toBe("text");
        if (hdrEv.kind !== "text" || binEv.kind !== "binary" || rdyEv.kind !== "text") continue;
        expect(hdrEv.frame.type).toBe("replica.bootstrapTable");
        expect(rdyEv.frame.type).toBe("replica.ready");
        expect(rdyEv.frame.id).toBe(`sub-${i}`);

        const tableId = Number(hdrEv.frame.tableId);
        const colKinds = hdrEv.frame.colKinds as ColumnKind[];
        const cols: PageCol[] = colKinds.map((k, idx) => ({ id: idx + 1, k }));
        const layout = layoutFromCols(tableId, cols);
        const parts = splitFrames(binEv.bytes);
        expect(parts).toHaveLength(2); // 1 F_PAGE (6 rows) + 1 F_END
        const pFrame = decodeFrame(parts[0]!, () => layout);
        const eFrame = decodeFrame(parts[1]!, () => layout);
        expect(pFrame.k).toBe(F_PAGE);
        expect(eFrame.k).toBe(F_END);
        if (pFrame.k === F_PAGE) {
          expect(pFrame.page.rows).toBe(6);
          expect(pFrame.page.get(2, 0)).toBe(`${tableNames[i]}-0`);
          expect(pFrame.page.get(4, 5)).toBe("Item 5");
        }
        decodedTables += 1;
      }
      expect(decodedTables).toBe(33);

      // Trailing watermark + replica.bootstrapComplete in exact order.
      const tail = orderedOut.slice(33 * 3);
      expect(tail.map((e) => (e.kind === "text" ? e.frame.type : "binary"))).toEqual([
        "replica.watermark",
        "replica.bootstrapComplete",
      ]);
      const complete = tail[1]!;
      if (complete.kind === "text") {
        expect(complete.frame).toMatchObject({ id: "boot-e2e", opened: 33, errors: 0, packed: true, tables: 33 });
      }
    });
  });
});
