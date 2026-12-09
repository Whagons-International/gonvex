// End-to-end workerd assembly tests for Cloudflare DOD #1:
//   1. Live WLP1 Commit Delivery: real AssemblyTenant reducer commits -> `_gonvex_tx_changes` ->
//      `committed()` -> hoisted WLP1 binary frames delivered to `replicaPackedPages: 1` sockets
//      while legacy JSON sockets on the SAME tenant continue receiving normal JSON frames
//      (tested in both `"dual"` and `"triggerless"` modes, with visibility enforcement).
//   2. Visibility-Safe R2 Checkpoints: VisibilityPlan-driven compaction into `public`, `admin`,
//      and pre-filtered `class-<hash>` partitions + live `checkpointVisibilityClass` embedded in
//      signed `wlt1.` edge tokens via `POST /auth/edge-token` + stateless 403 enforcement at the edge.

import { env, runInDurableObject } from "cloudflare:test";
import { afterEach, describe, expect, it } from "vitest";
import {
  F_COMMIT,
  F_PAGE,
  decodeFrame,
  layoutFromCols,
  splitFrames,
  type PageCol,
} from "../../codec/index";
import {
  EdgeAuthVerifier,
  exportPrivateKeyBase64Url,
  exportPublicKeyBase64Url,
  generateEdgeSigningKey,
} from "../../edge-auth/index";
import {
  parseLatestPointer,
  parseManifest,
} from "../../checkpoint/index";
import { defaultTxTableId, readTxSeq } from "../../tx-log/index";
import type { Wlp1DeliveryBatch } from "../../delivery/wlp1-delivery";
import type { ReplicaDelivery } from "../../delivery/protocol";
import { Session } from "../../session/session";
import type { Ports, SocketView, TenantSession } from "../../session/ports";
import { NOTHING_NEGOTIATED } from "../../session/capabilities";
import { MODULE_KEY } from "../../reducer/tenant";
import { manifest as fixtureManifest } from "./catalog";
import {
  mintEdgeTokenForSession,
  resetEdgeAuthCache,
  type EdgeAuthEnv,
} from "../edge-auth";
import {
  handleCheckpointEdgeRequest,
  type EdgeCheckpointEnv,
} from "../checkpoints";
import type { AssemblyTenant } from "../tenant";
import { SessionControlObject } from "../control";
import { sha256Hex } from "../../../control/src/util";

type TestEnv = typeof env & {
  CHECKPOINTS: R2Bucket;
  TENANT: DurableObjectNamespace<AssemblyTenant>;
  REAL_CONTROL: DurableObjectNamespace;
};

afterEach(() => {
  resetEdgeAuthCache();
});

async function makeKeyEnv(kid = "edge-dod1-k1"): Promise<{
  kid: string;
  privateKeyB64: string;
  publicKeyB64: string;
  edgeEnv: EdgeAuthEnv;
  verifier: EdgeAuthVerifier;
}> {
  const pair = await generateEdgeSigningKey(kid);
  const privateKeyB64 = await exportPrivateKeyBase64Url(pair.privateKey);
  const publicKeyB64 = await exportPublicKeyBase64Url(pair.publicKey);
  const verifier = new EdgeAuthVerifier();
  await verifier.addBase64UrlPublicKey(kid, publicKeyB64);
  return {
    kid,
    privateKeyB64,
    publicKeyB64,
    edgeEnv: {
      GONVEX_EDGE_AUTH_KID: kid,
      GONVEX_EDGE_AUTH_PRIVATE_KEY: privateKeyB64,
      GONVEX_EDGE_AUTH_PUBLIC_KEYS: `${kid}:${publicKeyB64}`,
    },
    verifier,
  };
}

function makeTenantSession(
  tenantId: string,
  opts: { projectId?: string; accountId: string; memberId: string; role: string; permissions?: Record<string, unknown>; membershipRev?: number },
): TenantSession {
  const projectId = opts.projectId ?? "p";
  return {
    identity: {
      projectId,
      account: {
        id: opts.accountId,
        email: `${opts.memberId}@dod1.test`,
        emailVerified: true,
        name: opts.memberId,
        avatarUrl: "",
        provider: "password",
      },
    },
    route: { projectId, tenantId, databaseUrl: `do://tenant/${tenantId}` },
    member: {
      id: opts.memberId,
      accountId: opts.accountId,
      status: "active",
      displayName: opts.memberId,
      avatarUrl: "",
      role: opts.role,
      permissions: (opts.permissions ?? {}) as TenantSession["member"]["permissions"],
      membershipRevision: opts.membershipRev ?? 1,
    },
    admissionRevision: 0,
    delegation: null,
    developerSession: null,
    anonymous: false,
  };
}

describe("Cloudflare DOD #1: Live WLP1 Commit Delivery + Visibility-Safe R2 Checkpoints", () => {
  it("delivers live reducer commits as WLP1 binary frames to replicaPackedPages:1 clients and normal JSON to legacy clients on the same tenant (dual & triggerless)", async () => {
    const testEnv = env as unknown as TestEnv;
    const tenantId = `dod-live-wlp1-${crypto.randomUUID().slice(0, 8)}`;
    const tenantStub = testEnv.TENANT.getByName(tenantId);

    // Build a manifest extending the fixture module with a public board replica + visibility plan.
    const boardPlan = {
      version: 2,
      permissionTables: [],
      table: "board",
      key: "id",
      sets: {},
      where: { operator: "public" },
    };
    const manifestWithVisibility: Record<string, unknown> = {
      ...fixtureManifest,
      functions: {
        ...fixtureManifest.functions,
        "board.list": {
          kind: "query",
          handler: "noop",
          args: { kind: "any" },
          result: { kind: "any" },
          delivery: "replica",
          replica: {
            table: "board",
            key: "id",
            columns: ["id", "title", "position", "bumps"],
            equalFilters: {},
            excludeWhenSet: [],
            orderBy: "id",
            orderDirection: "asc",
            mode: "full",
            maxRows: 0,
            maxBytes: 0,
          },
        },
        "probe.write": {
          ...fixtureManifest.functions["probe.write"],
          internal: false,
          interactive: true,
        },
      },
      visibility: {
        board: boardPlan,
      },
    };

    const result = await runInDurableObject(tenantStub, async (rawInst, state) => {
      const tenant = rawInst as unknown as AssemblyTenant;
      const sql = state.storage.sql;

      // Activate manifest + create fixture tables and active members.
      await tenant.activate("p", manifestWithVisibility, null);
      sql.exec(`
        CREATE TABLE IF NOT EXISTS members (
          id TEXT PRIMARY KEY,
          account_id TEXT NOT NULL,
          status TEXT NOT NULL,
          display_name TEXT NOT NULL,
          avatar_url TEXT NOT NULL DEFAULT '',
          role TEXT NOT NULL,
          permissions TEXT NOT NULL DEFAULT '{}',
          membership_revision INTEGER NOT NULL DEFAULT 1,
          updated_at INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS board (
          id TEXT PRIMARY KEY,
          title TEXT NOT NULL,
          position INTEGER NOT NULL,
          bumps INTEGER NOT NULL
        );
      `);
      sql.exec(
        `INSERT OR REPLACE INTO members (id, account_id, status, display_name, role, permissions, membership_revision, updated_at)
         VALUES ('mem_packed', 'acc_packed', 'active', 'Packed User', 'member', '{}', 1, 1000),
                ('mem_legacy', 'acc_legacy', 'active', 'Legacy User', 'member', '{}', 1, 1000)`,
      );
      // Install capture triggers AFTER seeding existing members (matching an already-admitted tenant).
      const { installChangeFeed, directSql } = await import("../../capture/index");
      state.storage.transactionSync(() => installChangeFeed(directSql(sql)));

      // Intercept gateway RPCs on this tenant's env to route directly into real Session instances!
      const packedSessionData = makeTenantSession(tenantId, { accountId: "acc_packed", memberId: "mem_packed", role: "member" });
      const legacySessionData = makeTenantSession(tenantId, { accountId: "acc_legacy", memberId: "mem_legacy", role: "member" });

      const makeStubPorts = (sess: TenantSession): Ports => ({
        control: {
          project: async () => ({ ok: true, value: null }),
          loadSessionIdentity: async () => ({ ok: true, value: sess.identity }),
          authenticateSession: async () => ({ ok: true, value: sess }),
          authenticateImpersonation: async () => ({ ok: false, kind: "InvalidSession", message: "unused" }),
          resolvePublicTenant: async () => ({ ok: false, kind: "NoTenantMembership", message: "unused" }),
          revalidate: async (items) => items.map(() => true),
          dispatch: async () => [],
        },
        modules: {
          module: async () => ({ artifactHash: "assembly-boundary-fixture", clientContract: null }),
          epoch: async () => "e1",
        },
        tenants: {
          dispatch: async (view, frame) => tenant.dispatch(view, frame),
        },
      });

      const packedText: string[] = [];
      const packedBinary: Uint8Array[] = [];
      const packedWs = Session.open({
        connectionId: "conn-packed-live",
        publicTransport: false,
        ports: makeStubPorts(packedSessionData),
        ready: { runtimeVersion: "test", presence: false, packedPages: true },
        host: "gw-live-0",
        sink: {
          send: (text) => packedText.push(text),
          sendBinary: (bytes) => packedBinary.push(bytes),
          close: () => {},
        },
      });
      await packedWs.receive(JSON.stringify({
        type: "auth",
        id: "auth-p",
        token: "tok",
        project: "p",
        tenant: tenantId,
        capabilities: { replicaPackedPages: 1, replicaSnapshotPages: 1 },
      }));

      const legacyText: string[] = [];
      const legacyBinary: Uint8Array[] = [];
      const legacyWs = Session.open({
        connectionId: "conn-legacy-live",
        publicTransport: false,
        ports: makeStubPorts(legacySessionData),
        ready: { runtimeVersion: "test", presence: false, packedPages: true },
        host: "gw-live-0",
        sink: {
          send: (text) => legacyText.push(text),
          sendBinary: (bytes) => legacyBinary.push(bytes),
          close: () => {},
        },
      });
      await legacyWs.receive(JSON.stringify({
        type: "auth",
        id: "auth-l",
        token: "tok",
        project: "p",
        tenant: tenantId,
        capabilities: { replicaSnapshotPages: 1 },
      }));

      const sessionsById = new Map<string, Session>([
        ["conn-packed-live", packedWs],
        ["conn-legacy-live", legacyWs],
      ]);

      const receivedWlp1Batches: Wlp1DeliveryBatch[] = [];
      const receivedJsonPayloads: ReplicaDelivery[] = [];
      const applyJsonPayload = (payload: ReplicaDelivery) => {
        receivedJsonPayloads.push(payload);
        const initialCompletions: Record<string, unknown> = {};
        for (const [cid, work] of Object.entries(payload.sockets)) {
          const s = sessionsById.get(cid);
          if (!s) continue;
          const completed = s.replicaDelivery(payload, work);
          if (work.initialCompletions?.length) initialCompletions[cid] = completed;
        }
        return {
          v: 1,
          sockets: Object.keys(payload.sockets).length,
          ...(Object.keys(initialCompletions).length ? { initialCompletions } : {}),
        };
      };
      const fakeGwStub = {
        deliverWlp1: async (batch: Wlp1DeliveryBatch) => {
          receivedWlp1Batches.push(batch);
          let delivered = 0;
          let skippedLegacy = 0;
          for (const target of batch.targets) {
            const bytes = batch.shared[target.classIndex]!;
            for (const cid of target.connectionIds) {
              const s = sessionsById.get(cid);
              if (!s) continue;
              if (s.deliverWlp1(bytes, batch.seq)) delivered++;
              else skippedLegacy++;
            }
          }
          return { v: 1 as const, sockets: delivered, skippedLegacy };
        },
        deliverReplica: async (_tid: string, payload: ReplicaDelivery) => applyJsonPayload(payload),
        deliverReplicaInitial: async (_tid: string, payload: ReplicaDelivery) => applyJsonPayload(payload),
        deliverReplicaBatch: async (_tid: string, payloads: ReplicaDelivery[]) =>
          payloads.map((p) => ({ receipt: applyJsonPayload(p) })),
      };

      const mutableEnv = (tenant as unknown as { env: Record<string, unknown> }).env;
      mutableEnv.GONVEX_PACKED_PAGES = "1";
      mutableEnv.GATEWAY = {
        get: () => fakeGwStub,
        getByName: () => fakeGwStub,
        idFromName: (name: string) => name,
      };
      await tenant.attachGateway("gw-live-0");

      // Switch tenant to "dual" mode (captures both legacy sync log and compact _gonvex_tx_changes).
      const dualMode = await tenant.operatorTxLogMode({ mode: "dual" });
      expect(dualMode.ok).toBe(true);
      expect(dualMode.mode).toBe("dual");

      // Open replicas through the real Session.receive -> AssemblyTenant.dispatch path for BOTH sockets!
      await packedWs.receive(JSON.stringify({
        type: "replica.open",
        id: "sub-packed",
        path: "board.list",
        args: {},
      }));
      await legacyWs.receive(JSON.stringify({
        type: "replica.open",
        id: "sub-legacy",
        path: "board.list",
        args: {},
      }));
      await tenant.delivery.settled();
      await new Promise((r) => setTimeout(r, 25));

      const packedTextBeforeCommit = packedText.length;
      const legacyTextBeforeCommit = legacyText.length;

      // 1. Live Reducer Commit in "dual" mode via real Session.receive -> AssemblyTenant.dispatch!
      const packedView: SocketView = {
        ...packedWs.view(),
        negotiated: { ...NOTHING_NEGOTIATED, snapshotPages: true, packedPages: true },
      };
      const reply1 = await tenant.dispatch(packedView, {
        type: "reducer.call",
        id: "cmd-dual-1",
        path: "probe.write",
        args: { id: "card-dual-1" },
      });
      await tenant.settledWlp1();
      await tenant.delivery.settled();
      await new Promise((r) => setTimeout(r, 25));

      const txSeqAfterDual = readTxSeq(sql);
      const txChangesDual = sql.exec("SELECT seq, tbl, rid, op FROM _gonvex_tx_changes ORDER BY seq, tbl, rid").toArray();
      const packedTextAfterDual = packedText.slice(packedTextBeforeCommit);
      const legacyTextAfterDual = legacyText.slice(legacyTextBeforeCommit);

      // 2. Cut over to "triggerless" mode and execute a second live reducer commit!
      const cutover = await tenant.operatorTxLogMode({ mode: "triggerless", force: true });
      expect(cutover.ok).toBe(true);
      expect(cutover.mode).toBe("triggerless");
      expect(cutover.legacyTriggerCount).toBe(0);

      const syncCountBeforeTriggerless = sql
        .exec<{ n: number }>("SELECT count(*) AS n FROM _gonvex_sync_changes")
        .one().n;

      const reply2 = await tenant.dispatch(packedView, {
        type: "reducer.call",
        id: "cmd-trig-2",
        path: "probe.write",
        args: { id: "card-triggerless-2" },
      });
      await tenant.settledWlp1();

      const syncCountAfterTriggerless = sql
        .exec<{ n: number }>("SELECT count(*) AS n FROM _gonvex_sync_changes")
        .one().n;
      const txSeqAfterTriggerless = readTxSeq(sql);
      const liveStats = tenant.liveWlp1Stats();

      return {
        reply1,
        reply2,
        txSeqAfterDual,
        txChangesDual,
        packedBinaryCount: packedBinary.length,
        packedBinary0: packedBinary[0] ? Array.from(packedBinary[0]) : null,
        packedBinary1: packedBinary[1] ? Array.from(packedBinary[1]) : null,
        legacyBinaryCount: legacyBinary.length,
        packedTextAfterDual,
        legacyTextAfterDual,
        wlp1BatchCount: receivedWlp1Batches.length,
        syncCountBeforeTriggerless,
        syncCountAfterTriggerless,
        txSeqAfterTriggerless,
        liveStats,
      };
    });

    // Verify reducer replies succeeded!
    expect(result.reply1[0]).toContain('"type":"reducer.result"');
    expect(result.reply1[0]).toContain('"card-dual-1"');
    expect(result.reply2[0]).toContain('"type":"reducer.result"');
    expect(result.reply2[0]).toContain('"card-triggerless-2"');

    // Verify `_gonvex_tx_changes` captured commit 1 (dual) and commit 2 (triggerless with 0 legacy sync writes!).
    expect(result.txSeqAfterDual).toBe(1);
    expect(result.txChangesDual.length).toBeGreaterThanOrEqual(1);
    expect(result.txSeqAfterTriggerless).toBe(2);
    expect(result.syncCountAfterTriggerless).toBe(result.syncCountBeforeTriggerless); // 0 legacy trigger writes!

    // Verify WLP1 binary delivery hit the packedPages socket TWICE (once per commit) and NEVER hit the legacy socket.
    expect(result.wlp1BatchCount).toBe(2);
    expect(result.packedBinaryCount).toBe(2);
    expect(result.legacyBinaryCount).toBe(0);

    // Decode WLP1 binary frames for commit 1 and commit 2!
    const boardTblId = defaultTxTableId("board");
    const boardCols: readonly PageCol[] = [
      { id: 1, k: "j" }, // id
      { id: 2, k: "j" }, // title
      { id: 3, k: "t" }, // position
      { id: 4, k: "t" }, // bumps
    ];
    const boardLayout = layoutFromCols(boardTblId, boardCols);

    const frames1 = splitFrames(new Uint8Array(result.packedBinary0!));
    expect(frames1.length).toBe(2); // F_PAGE + F_COMMIT
    const f1Page = decodeFrame(frames1[0]!, () => boardLayout);
    const f1Commit = decodeFrame(frames1[1]!, () => boardLayout);
    expect(f1Page.k).toBe(F_PAGE);
    if (f1Page.k === F_PAGE) {
      expect(f1Page.t).toBe(boardTblId);
      expect(f1Page.page.rows).toBe(1);
      expect(f1Page.page.get(2, 0)).toBe("card-dual-1");
      expect(f1Page.page.get(3, 0)).toBe("card-dual-1");
    }
    expect(f1Commit.k).toBe(F_COMMIT);
    if (f1Commit.k === F_COMMIT) expect(f1Commit.seq).toBe(1);

    const frames2 = splitFrames(new Uint8Array(result.packedBinary1!));
    expect(frames2.length).toBe(2); // F_PAGE + F_COMMIT
    const f2Page = decodeFrame(frames2[0]!, () => boardLayout);
    const f2Commit = decodeFrame(frames2[1]!, () => boardLayout);
    expect(f2Page.k).toBe(F_PAGE);
    if (f2Page.k === F_PAGE) {
      expect(f2Page.t).toBe(boardTblId);
      expect(f2Page.page.rows).toBe(1);
      expect(f2Page.page.get(2, 0)).toBe("card-triggerless-2");
    }
    expect(f2Commit.k).toBe(F_COMMIT);
    if (f2Commit.k === F_COMMIT) expect(f2Commit.seq).toBe(2);

    // Verify coexistence in dual mode:
    // - Legacy JSON socket received normal JSON replica.transaction / replica.delta containing "card-dual-1"!
    expect(result.legacyTextAfterDual.some((t) => t.includes("card-dual-1"))).toBe(true);
    expect(result.legacyTextAfterDual.some((t) => t.includes('"type":"replica.delta"') || t.includes('"type":"replica.transaction"'))).toBe(true);
    // - PackedPages socket did NOT receive duplicate JSON replica delta rows!
    expect(result.packedTextAfterDual.some((t) => t.includes("card-dual-1"))).toBe(false);

    // Verify live fan-out stats reflect hoisted O(tables) read + 1 packed + 1 legacy subscriber!
    expect(result.liveStats?.sqlStatements).toBe(1);
    expect(result.liveStats?.packedSubscribers).toBe(1);
    expect(result.liveStats?.legacySubscribers).toBe(1);
  });

  it("compacts VisibilityPlan-partitioned R2 checkpoints (public / admin / class-*) and enforces signed wlt1. visibilityClass from POST /auth/edge-token", async () => {
    const testEnv = env as unknown as TestEnv;
    const tenantId = `dod-safe-cp-${crypto.randomUUID().slice(0, 8)}`;
    const projectId = "proj-safe-cp";
    const { edgeEnv, verifier } = await makeKeyEnv("k-safe-cp-1");
    const tenantStub = testEnv.TENANT.getByName(tenantId);

    const visibilityManifest: Record<string, unknown> = {
      functions: {},
      schema: { tables: {}, controlPlaneTables: {}, tenantTables: {} },
      module: { language: "typescript", hash: "safe-cp-v1", generation: 1, files: {} },
      visibility: {
        announcements: {
          version: 2,
          permissionTables: ["workspace_members"],
          table: "announcements",
          key: "id",
          sets: {},
          where: { operator: "public" },
        },
        tasks: {
          version: 2,
          permissionTables: ["workspace_members"],
          table: "tasks",
          key: "id",
          sets: {
            workspaces: {
              kind: "principal",
              table: "workspace_members",
              alias: "",
              select: "workspace_id",
              selectFrom: "",
              joins: [],
              where: [{ table: "", column: "member_id", context: "member.id", value: null }],
            },
          },
          where: {
            operator: "or",
            children: [
              { operator: "role", value: "admin" },
              { operator: "inSet", column: "workspace_id", set: "workspaces" },
            ],
          },
        },
        audit_logs: {
          version: 2,
          permissionTables: ["workspace_members"],
          table: "audit_logs",
          key: "id",
          sets: {},
          where: { operator: "role", value: "admin" },
        },
        private_notes: {
          version: 2,
          permissionTables: ["workspace_members"],
          table: "private_notes",
          key: "id",
          sets: {},
          where: { operator: "eqContext", column: "owner_id", context: "member.id" },
        },
      },
    };

    // 1. Seed tenant tables, manifest, 4 active members (admin, ws1, ws2, empty-ws), and compact!
    const { compactReport, adminScope, ws1Scope, ws2Scope, emptyWsScope } = await runInDurableObject(
      tenantStub,
      async (rawInst, state) => {
        const tenant = rawInst as unknown as AssemblyTenant;
        const sql = state.storage.sql;

        state.storage.kv.put(MODULE_KEY, { projectId, manifest: visibilityManifest });
        sql.exec(`
          CREATE TABLE IF NOT EXISTS _gonvex_sync_clock (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            epoch TEXT NOT NULL,
            revision INTEGER NOT NULL,
            retained_revision INTEGER NOT NULL
          );
          INSERT OR REPLACE INTO _gonvex_sync_clock (singleton, epoch, revision, retained_revision) VALUES (1, 'ep1', 10, 0);

          CREATE TABLE IF NOT EXISTS members (
            id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            status TEXT NOT NULL,
            display_name TEXT NOT NULL,
            avatar_url TEXT NOT NULL DEFAULT '',
            role TEXT NOT NULL,
            permissions TEXT NOT NULL DEFAULT '{}',
            membership_revision INTEGER NOT NULL DEFAULT 1,
            updated_at INTEGER NOT NULL DEFAULT 0
          );
          CREATE TABLE IF NOT EXISTS workspace_members (
            id TEXT PRIMARY KEY,
            member_id TEXT NOT NULL,
            workspace_id TEXT NOT NULL
          );
          CREATE TABLE IF NOT EXISTS announcements (
            rid INTEGER PRIMARY KEY,
            ver INTEGER NOT NULL,
            id TEXT NOT NULL,
            title TEXT NOT NULL
          );
          CREATE TABLE IF NOT EXISTS tasks (
            rid INTEGER PRIMARY KEY,
            ver INTEGER NOT NULL,
            id TEXT NOT NULL,
            workspace_id TEXT NOT NULL,
            title TEXT NOT NULL
          );
          CREATE TABLE IF NOT EXISTS audit_logs (
            rid INTEGER PRIMARY KEY,
            ver INTEGER NOT NULL,
            id TEXT NOT NULL,
            action TEXT NOT NULL
          );
          CREATE TABLE IF NOT EXISTS private_notes (
            rid INTEGER PRIMARY KEY,
            ver INTEGER NOT NULL,
            id TEXT NOT NULL,
            owner_id TEXT NOT NULL,
            body TEXT NOT NULL
          );
          CREATE TABLE IF NOT EXISTS internal_secrets (
            rid INTEGER PRIMARY KEY,
            ver INTEGER NOT NULL,
            secret TEXT NOT NULL
          );
        `);

        sql.exec(`
          INSERT INTO members (id, account_id, status, display_name, role, permissions, membership_revision) VALUES
            ('mem_admin', 'acc_admin', 'active', 'Admin', 'admin', '{}', 1),
            ('mem_ws1',   'acc_ws1',   'active', 'WS1 Member', 'member', '{}', 1),
            ('mem_ws2',   'acc_ws2',   'active', 'WS2 Member', 'member', '{}', 1),
            ('mem_none',  'acc_none',  'active', 'No-WS Member', 'member', '{}', 1);

          INSERT INTO workspace_members (id, member_id, workspace_id) VALUES
            ('wm1', 'mem_ws1', 'ws-1'),
            ('wm2', 'mem_ws2', 'ws-2');

          INSERT INTO announcements (rid, ver, id, title) VALUES
            (1, 1, 'ann_1', 'Public Holiday'),
            (2, 1, 'ann_2', 'Safety Briefing');

          INSERT INTO tasks (rid, ver, id, workspace_id, title) VALUES
            (1, 1, 't1', 'ws-1', 'WS1 Clean Lobby'),
            (2, 1, 't2', 'ws-1', 'WS1 Check Boiler'),
            (3, 1, 't3', 'ws-2', 'WS2 Inspect Roof'),
            (4, 1, 't4', 'ws-2', 'WS2 Lock Gate');

          INSERT INTO audit_logs (rid, ver, id, action) VALUES
            (1, 1, 'aud_1', 'admin.rotated_keys');

          INSERT INTO private_notes (rid, ver, id, owner_id, body) VALUES
            (1, 1, 'pn_1', 'mem_ws1', 'Secret personal note');

          INSERT INTO internal_secrets (rid, ver, secret) VALUES
            (1, 1, 'MUST_NEVER_BE_COMPACTED');
        `);

        const compactReport = await tenant.operatorCompactCheckpoints({ force: true, compactClasses: true });

        const adminScope = await tenant.checkpointVisibilityClass(
          makeTenantSession(tenantId, { projectId, accountId: "acc_admin", memberId: "mem_admin", role: "admin" }),
        );
        const ws1Scope = await tenant.checkpointVisibilityClass(
          makeTenantSession(tenantId, { projectId, accountId: "acc_ws1", memberId: "mem_ws1", role: "member" }),
        );
        const ws2Scope = await tenant.checkpointVisibilityClass(
          makeTenantSession(tenantId, { projectId, accountId: "acc_ws2", memberId: "mem_ws2", role: "member" }),
        );
        const emptyWsScope = await tenant.checkpointVisibilityClass(
          makeTenantSession(tenantId, { projectId, accountId: "acc_none", memberId: "mem_none", role: "member" }),
        );

        return { compactReport, adminScope, ws1Scope, ws2Scope, emptyWsScope };
      },
    );

    expect(compactReport.skipped).toBe(false);
    expect(compactReport.partitions).toBeDefined();

    // Verify public partition contains ONLY `announcements` (zero tasks, audit_logs, private_notes, internal_secrets)!
    const pubPart = compactReport.partitions!.public!;
    expect(pubPart).toBeDefined();
    expect(pubPart.manifest.tables.map((t) => t.name)).toEqual(["announcements"]);
    expect(pubPart.manifest.totalRows).toBe(2);

    // Verify admin partition contains ONLY admin-unrestricted tables (`audit_logs`, `tasks`) — NEVER `private_notes` or `internal_secrets`!
    const adminPart = compactReport.partitions!.admin!;
    expect(adminPart).toBeDefined();
    expect(adminPart.manifest.tables.map((t) => t.name).sort()).toEqual(["audit_logs", "tasks"]);
    expect(adminPart.manifest.totalRows).toBe(5); // 4 tasks + 1 audit_log

    // Verify computed visibility classes:
    // - admin is unrestricted across all admin-partition tables (`audit_logs`, `tasks`), so gets `admin` + `isAdmin: true`
    //   while `private_notes` (eqContext member.id) stays completely excluded from both `admin` and `class-*` partitions!
    expect(adminScope).toEqual({ visibilityClass: "admin", isAdmin: true });
    expect(ws1Scope.isAdmin).toBe(false);
    expect(ws1Scope.visibilityClass).toMatch(/^class-[0-9a-f]{16}$/);
    expect(ws2Scope.isAdmin).toBe(false);
    expect(ws2Scope.visibilityClass).toMatch(/^class-[0-9a-f]{16}$/);
    expect(ws1Scope.visibilityClass).not.toBe(ws2Scope.visibilityClass);
    expect(emptyWsScope.isAdmin).toBe(false);
    expect(emptyWsScope.visibilityClass).toMatch(/^class-[0-9a-f]{16}$/);
    expect(emptyWsScope.visibilityClass).not.toBe(ws1Scope.visibilityClass);

    const ws1Part = compactReport.partitions![ws1Scope.visibilityClass]!;
    expect(ws1Part).toBeDefined();
    // ws1's class partition has `tasks` (2 WS1 rows only) and `audit_logs` (0 rows visible to member) — ZERO `private_notes`, ZERO `internal_secrets`!
    const ws1TasksTable = ws1Part.manifest.tables.find((t) => t.name === "tasks")!;
    expect(ws1TasksTable.totalRows).toBe(2);
    const ws1AuditTable = ws1Part.manifest.tables.find((t) => t.name === "audit_logs")!;
    expect(ws1AuditTable.totalRows).toBe(0);
    expect(ws1Part.manifest.tables.some((t) => t.name === "private_notes")).toBe(false);
    expect(ws1Part.manifest.tables.some((t) => t.name === "internal_secrets")).toBe(false);

    // 2. Verify POST /auth/edge-token on SessionControlObject embeds the live authoritative visibilityClass from AssemblyTenant!
    const ctrlStub = testEnv.REAL_CONTROL.getByName(`ctrl-safe-cp-${crypto.randomUUID().slice(0, 8)}`);
    const rawSessionToken = "gvx_session_safe_cp_ws1_token";
    const edgeExchange = await runInDurableObject(ctrlStub, async (_rawCtrl, state) => {
      const ctrlEnv = {
        ...(testEnv as unknown as Record<string, unknown>),
        GONVEX_EDGE_AUTH_KID: edgeEnv.GONVEX_EDGE_AUTH_KID,
        GONVEX_EDGE_AUTH_PRIVATE_KEY: edgeEnv.GONVEX_EDGE_AUTH_PRIVATE_KEY,
        GONVEX_EDGE_AUTH_PUBLIC_KEYS: edgeEnv.GONVEX_EDGE_AUTH_PUBLIC_KEYS,
        TENANT: testEnv.TENANT,
      };
      const ctrl = new SessionControlObject(state, ctrlEnv as never);

      const sql = state.storage.sql;
      const now = Date.now();
      sql.exec(
        `INSERT OR REPLACE INTO gonvex_runtime_projects(id, name, database_mode, project_key, owner_email, auth_mode, description)
         VALUES (?, 'SafeCP', 'multiTenant', 'gvx_project_safecp', 'admin@dod1.test', 'gonvex-native', 'test')`,
        projectId,
      );
      sql.exec(
        `INSERT OR REPLACE INTO gonvex_runtime_tenants(relationship_id, project_id, tenant_id, name, database_name, database_url, status, description, provisioned, runtime_created)
         VALUES (?, ?, ?, 'SafeCP Tenant', ?, ?, 'active', 'test', 1, 1)`,
        tenantId,
        projectId,
        tenantId,
        `gonvex_tenant_${tenantId}`,
        `do://tenant/${tenantId}`,
      );
      sql.exec(
        `INSERT OR REPLACE INTO accounts(id, auth_realm_id, email, name, disabled_at, updated_at)
         VALUES ('acc_ws1', ?, 'ws1@dod1.test', 'WS1 Member', NULL, ?)`,
        projectId,
        now,
      );
      sql.exec(
        `INSERT OR REPLACE INTO account_tenant_index(account_id, tenant_id, member_id, status, tenant_membership_revision, updated_at)
         VALUES ('acc_ws1', ?, 'mem_ws1', 'active', 1, ?)`,
        tenantId,
        now,
      );
      sql.exec(
        `INSERT OR REPLACE INTO gonvex_auth_sessions(token_hash, project_id, account_id, family_id, expires_at)
         VALUES (?, ?, 'acc_ws1', 'fam_ws1', ?)`,
        sha256Hex(rawSessionToken),
        projectId,
        now + 3_600_000,
      );

      const res = await ctrl.fetch(
        new Request("https://api.whagons.test/auth/edge-token", {
          method: "POST",
          headers: {
            authorization: `Bearer ${rawSessionToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ project: projectId, tenant: tenantId }),
        }),
      );
      return { status: res.status, body: (await res.json()) as Record<string, unknown> };
    });

    expect(edgeExchange.status).toBe(200);
    expect(typeof edgeExchange.body.edgeToken).toBe("string");
    expect(edgeExchange.body.visibilityClass).toBe(ws1Scope.visibilityClass);
    expect(edgeExchange.body.isAdmin).toBe(false);

    // Verify the minted token's signed binary claims directly.
    const ws1Token = edgeExchange.body.edgeToken as string;
    const verifiedWs1 = await verifier.verifyToken(ws1Token);
    expect(verifiedWs1.kind).toBe("edge");
    if (verifiedWs1.kind !== "edge") throw new Error("expected edge claims");
    expect(verifiedWs1.claims.visibilityClass).toBe(ws1Scope.visibilityClass);
    expect(verifiedWs1.claims.isAdmin).toBeUndefined();

    // Also mint tokens for ws2 and admin (for edge authorization assertions).
    const ws2Minted = await mintEdgeTokenForSession(
      edgeEnv,
      makeTenantSession(tenantId, { projectId, accountId: "acc_ws2", memberId: "mem_ws2", role: "member" }),
      { visibilityClass: ws2Scope.visibilityClass, isAdmin: false },
    );
    const adminMinted = await mintEdgeTokenForSession(
      edgeEnv,
      makeTenantSession(tenantId, { projectId, accountId: "acc_admin", memberId: "mem_admin", role: "admin" }),
      { visibilityClass: "admin", isAdmin: true },
    );
    expect(ws2Minted).not.toBeNull();
    expect(adminMinted).not.toBeNull();

    // 3. Stateless edge serving with counting DO proxies (0 Tenant DO wakes, 0 Control DO calls)!
    const edgeCheckpointEnv: EdgeCheckpointEnv = {
      ...edgeEnv,
      CHECKPOINTS: testEnv.CHECKPOINTS,
    };

    const edgeGet = (path: string, tok: string) =>
      handleCheckpointEdgeRequest(
        new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/${path}`, {
          headers: { authorization: `Bearer ${tok}` },
        }),
        edgeCheckpointEnv,
      );

    // WS1 member CAN read public partition (200) and its own class partition (200).
    const ws1PubRes = await edgeGet("public/latest", ws1Token);
    expect(ws1PubRes?.status).toBe(200);
    const ws1PubLatest = parseLatestPointer(await ws1PubRes!.text());
    expect(ws1PubLatest.scope).toBe("public");
    expect(ws1PubLatest.totalRows).toBe(2);

    const ws1ClassLatestRes = await edgeGet(`${ws1Scope.visibilityClass}/latest`, ws1Token);
    expect(ws1ClassLatestRes?.status).toBe(200);
    const ws1ClassLatest = parseLatestPointer(await ws1ClassLatestRes!.text());
    const ws1ManifestRes = await edgeGet(
      `${ws1Scope.visibilityClass}/${ws1ClassLatest.epoch}/${ws1ClassLatest.seq}/manifest`,
      ws1Token,
    );
    expect(ws1ManifestRes?.status).toBe(200);
    const ws1Manifest = parseManifest(await ws1ManifestRes!.text());
    const ws1TasksManifest = ws1Manifest.tables.find((t) => t.name === "tasks")!;
    const ws1PageRes = await edgeGet(
      `${ws1Scope.visibilityClass}/${ws1ClassLatest.epoch}/${ws1ClassLatest.seq}/${ws1TasksManifest.tbl}/0`,
      ws1Token,
    );
    expect(ws1PageRes?.status).toBe(200);
    const taskCols: readonly PageCol[] = [
      { id: 1, k: "j" }, // id
      { id: 2, k: "j" }, // workspace_id
      { id: 3, k: "j" }, // title
    ];
    const ws1PageDecoded = decodeFrame(
      new Uint8Array(await ws1PageRes!.arrayBuffer()),
      () => layoutFromCols(ws1TasksManifest.tbl, taskCols),
    );
    expect(ws1PageDecoded.k).toBe(F_PAGE);
    if (ws1PageDecoded.k === F_PAGE) {
      expect(ws1PageDecoded.page.rows).toBe(2);
      const workspaces = [ws1PageDecoded.page.get(3, 0), ws1PageDecoded.page.get(3, 1)];
      expect(workspaces).toEqual(["ws-1", "ws-1"]); // ZERO ws-2 rows leaked!
    }

    // WS1 member gets 403 on admin partition AND on WS2's class partition!
    expect((await edgeGet("admin/latest", ws1Token))?.status).toBe(403);
    expect((await edgeGet(`admin/${adminPart.latest.epoch}/${adminPart.latest.seq}/manifest`, ws1Token))?.status).toBe(403);
    expect((await edgeGet(`${ws2Scope.visibilityClass}/latest`, ws1Token))?.status).toBe(403);

    // WS2 member gets 403 on WS1's class partition AND on admin partition, and 200 on its own class!
    expect((await edgeGet(`${ws1Scope.visibilityClass}/latest`, ws2Minted!.token))?.status).toBe(403);
    expect((await edgeGet("admin/latest", ws2Minted!.token))?.status).toBe(403);
    expect((await edgeGet(`${ws2Scope.visibilityClass}/latest`, ws2Minted!.token))?.status).toBe(200);

    // Admin gets 200 on BOTH public and admin partitions!
    expect((await edgeGet("public/latest", adminMinted!.token))?.status).toBe(200);
    expect((await edgeGet("admin/latest", adminMinted!.token))?.status).toBe(200);
  });

  it("fails closed (403 for non-admin, 200 for admin) on no-manifest auto-discovered checkpoints", async () => {
    const testEnv = env as unknown as TestEnv;
    const tenantId = `dod-nomanifest-${crypto.randomUUID().slice(0, 8)}`;
    const { edgeEnv } = await makeKeyEnv("k-nomanifest-1");
    const tenantStub = testEnv.TENANT.getByName(tenantId);

    await runInDurableObject(tenantStub, async (rawInst, state) => {
      const tenant = rawInst as unknown as AssemblyTenant;
      state.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS work_items (
          id TEXT PRIMARY KEY,
          title TEXT NOT NULL
        );
        INSERT INTO work_items (id, title) VALUES ('w1', 'Internal item');
      `);
      await tenant.operatorCompactCheckpoints({ force: true });
    });

    const memberTok = (await mintEdgeTokenForSession(
      edgeEnv,
      makeTenantSession(tenantId, { accountId: "acc_m", memberId: "mem_m", role: "member" }),
    ))!.token;
    const adminTok = (await mintEdgeTokenForSession(
      edgeEnv,
      makeTenantSession(tenantId, { accountId: "acc_a", memberId: "mem_a", role: "admin" }),
    ))!.token;

    const edgeCheckpointEnv: EdgeCheckpointEnv = {
      ...edgeEnv,
      CHECKPOINTS: testEnv.CHECKPOINTS,
    };

    const memberGet = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, {
        headers: { authorization: `Bearer ${memberTok}` },
      }),
      edgeCheckpointEnv,
    );
    expect(memberGet?.status).toBe(403);

    const memberHead = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, {
        method: "HEAD",
        headers: { authorization: `Bearer ${memberTok}` },
      }),
      edgeCheckpointEnv,
    );
    expect(memberHead?.status).toBe(403);

    const adminGet = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, {
        headers: { authorization: `Bearer ${adminTok}` },
      }),
      edgeCheckpointEnv,
    );
    expect(adminGet?.status).toBe(200);
  });
});
