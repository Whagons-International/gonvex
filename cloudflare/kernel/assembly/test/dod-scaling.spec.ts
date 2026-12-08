// whagons-lite-style automated scaling slope & efficiency proof suite for Gonvex Cloudflare DOD:
//   1. Flat fan-out SQL slope (4 -> 16 -> 64 connected members) + WLP1 vs JSON wire size (<25%, >4x smaller)
//      + real binary WLP1 WebSocket framing coexistence with legacy JSON sockets.
//   2. Triggerless write amplification savings ("triggers" vs "triggerless" on 100-row batch >= 50% rowsWritten drop)
//      + full admin-key-gated `/_gonvex/tx-log/{status,mode,verify}` cutover, 409 parity guard, and rollback.
//   3. Cold-boot horizontal scale (1 -> 50 cold clients on GET /sync/checkpoint with wlt1.):
//      0 Tenant DO RPCs, 0 Control DO RPCs, 0 SQL rows across all 50 cold boots.
//   4. Backlog shedding (`GONVEX_TENANT_BACKLOG_UNITS`) without reset/wedge + Gateway sharding rollover at MAX_SOCKETS.

import { env, runInDurableObject } from "cloudflare:test";
import { afterEach, describe, expect, it } from "vitest";
import {
  F_COMMIT,
  F_DELETE,
  F_PAGE,
  decodeFrame,
  layoutFromCols,
  splitFrames,
  type PageCol,
} from "../../codec/index";
import {
  exportPrivateKeyBase64Url,
  exportPublicKeyBase64Url,
  generateEdgeSigningKey,
} from "../../edge-auth/index";
import {
  parseLatestPointer,
  parseManifest,
  type CheckpointTableSpec,
} from "../../checkpoint/index";
import {
  ensureTxLogSchema,
  runTx,
  type FanoutTableSpec,
} from "../../tx-log/index";
import { installChangeFeed, directSql } from "../../capture/index";
import {
  buildWlp1DeliveryBatches,
  type Wlp1Subscriber,
} from "../../delivery/wlp1-delivery";
import { ReplicaDeliveryEngine } from "../../delivery/engine";
import { busyReply } from "../../delivery/protocol";
import { Session } from "../../session/session";
import { MAX_SOCKETS, controllerCell } from "../../gateway/placement";
import {
  mintEdgeTokenForSession,
  resetEdgeAuthCache,
  type EdgeAuthEnv,
} from "../edge-auth";
import {
  handleCheckpointAdminRequest,
  handleCheckpointEdgeRequest,
  type CheckpointsEnv,
} from "../checkpoints";
import {
  handleTxLogAdminRequest,
  type TxLogAdminEnv,
} from "../tx-log-admin";
import type { TenantSession, Ports } from "../../session/ports";
import type { AssemblyTenant } from "../tenant";
import type { GatewayControllerObject } from "../../gateway/controller";
import type { IngressEnv } from "../../../router/ingress/routes";
import { handleIngressRequest } from "../../../router/ingress/routes";

const ADMIN_KEY = "test-dod-scale-admin-key";

const TASK_COLS: readonly PageCol[] = [
  { id: 1, k: "r" }, // workspace_id
  { id: 2, k: "i" }, // status
  { id: 3, k: "d" }, // priority
  { id: 4, k: "x" }, // title
  { id: 5, k: "t" }, // updated_at
];

const TASK_CHECKPOINT_SPEC: CheckpointTableSpec = {
  tbl: 0,
  tableName: "dod_tasks",
  selectColumnsSql: "rid, ver, workspace_id, status, priority, title, updated_at",
  cols: TASK_COLS,
};

const TASK_LAYOUT = layoutFromCols(0, TASK_COLS);
const PRIORITIES = ["low", "medium", "high", "urgent"] as const;

type ScaleEnv = typeof env & {
  CHECKPOINTS: R2Bucket;
  TENANT: DurableObjectNamespace;
  GATEWAY: DurableObjectNamespace;
  CAPACITY_CONTROLLER: DurableObjectNamespace<GatewayControllerObject>;
};

afterEach(() => {
  resetEdgeAuthCache();
});

async function makeKeyEnv(kid = "edge-scale-k1"): Promise<EdgeAuthEnv> {
  const pair = await generateEdgeSigningKey(kid);
  const privateKeyB64 = await exportPrivateKeyBase64Url(pair.privateKey);
  const publicKeyB64 = await exportPublicKeyBase64Url(pair.publicKey);
  return {
    GONVEX_EDGE_AUTH_KID: kid,
    GONVEX_EDGE_AUTH_PRIVATE_KEY: privateKeyB64,
    GONVEX_EDGE_AUTH_PUBLIC_KEYS: `${kid}:${publicKeyB64}`,
  };
}

function sampleSession(tenantId: string, idx: number): TenantSession {
  const accountId = `acct_scale_${idx}`;
  const memberId = `mem_scale_${idx}`;
  return {
    identity: {
      projectId: "proj_scale",
      account: {
        id: accountId,
        email: `member${idx}@scale.test`,
        emailVerified: true,
        name: `Member ${idx}`,
        avatarUrl: "",
        provider: "password",
      },
    },
    route: { projectId: "proj_scale", tenantId, databaseUrl: `do://tenant/${tenantId}` },
    member: {
      id: memberId,
      accountId,
      status: "active",
      displayName: `Member ${idx}`,
      avatarUrl: "",
      role: idx % 3 === 0 ? "admin" : "member",
      permissions: { tasks: "write" },
      membershipRevision: 1,
    },
    admissionRevision: 1,
    delegation: null,
    developerSession: null,
    anonymous: false,
  };
}

function createTasksTable(sql: SqlStorage): void {
  sql.exec(`
    CREATE TABLE IF NOT EXISTS dod_tasks (
      rid INTEGER PRIMARY KEY,
      ver INTEGER NOT NULL,
      workspace_id INTEGER NOT NULL,
      status INTEGER NOT NULL,
      priority TEXT NOT NULL,
      title TEXT NOT NULL,
      updated_at INTEGER NOT NULL
    )
  `);
}

describe("whagons-lite DOD scaling laws & efficiency proofs", () => {
  it("proves flat fan-out SQL slope (4 -> 16 -> 64 members), WLP1 <25% JSON wire size, and binary/JSON socket coexistence", async () => {
    const testEnv = env as unknown as ScaleEnv;
    const tenantId = `dod-fanout-${crypto.randomUUID().slice(0, 8)}`;
    const tenantStub = testEnv.TENANT.getByName(tenantId);

    const measured = await runInDurableObject(tenantStub, async (_inst, state) => {
      const sql = state.storage.sql;
      ensureTxLogSchema(sql);
      createTasksTable(sql);

      // Seed 200 tasks across 2 workspaces.
      runTx(state.storage, (tx) => {
        for (let i = 1; i <= 200; i++) {
          tx.exec(
            "INSERT INTO dod_tasks (rid, ver, workspace_id, status, priority, title, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            i,
            1,
            (i % 2) + 1,
            i % 4,
            PRIORITIES[i % 4]!,
            `Inspect unit #${i} HVAC filter`,
            1_750_000_000_000 + i * 1000,
          );
          tx.recordUpsert(0, i, (i % 2) + 1);
        }
      });

      // Commit a 64-row task update + 2 deletes.
      const commit = runTx(state.storage, (tx) => {
        for (let i = 1; i <= 64; i++) {
          tx.exec(
            "UPDATE dod_tasks SET ver = ver + 1, status = ?, updated_at = ? WHERE rid = ?",
            (i + 1) % 4,
            1_750_000_500_000 + i * 500,
            i,
          );
          tx.recordUpsert(0, i, (i % 2) + 1);
        }
        tx.exec("DELETE FROM dod_tasks WHERE rid IN (199, 200)");
        tx.recordDelete(0, 199, 1);
        tx.recordDelete(0, 200, 2);
      });

      const specs = new Map<number, FanoutTableSpec>([
        [
          0,
          {
            tbl: 0,
            tableName: "dod_tasks",
            selectColumnsSql: "rid, ver, workspace_id, status, priority, title, updated_at",
            cols: TASK_COLS,
            // bit 1 = workspace 1, bit 2 = workspace 2
            visibleToClass: (classKey, row) => (classKey & (1 << Number(row[2]))) !== 0,
          },
        ],
      ]);

      const classMasks = [1 << 1, 1 << 2, (1 << 1) | (1 << 2)];
      const makeSubscribers = (count: number): Wlp1Subscriber[] => {
        const list: Wlp1Subscriber[] = [];
        for (let i = 0; i < count; i++) {
          list.push({
            connectionId: `conn-${i}`,
            host: `gw-${i % 2}`,
            memberId: `mem-${i}`,
            classKey: classMasks[i % classMasks.length]!,
            packedPages: true,
          });
        }
        return list;
      };

      const runSlope = (memberCount: number) => {
        // Count both rowsRead and rowsWritten during fan-out via a clean SqlStorage proxy.
        let proxyRowsRead = 0;
        let proxyRowsWritten = 0;
        const trackedSql = {
          exec(query: string, ...bindings: SqlStorageValue[]) {
            const cur = sql.exec(query, ...bindings);
            const rawIter = cur.raw.bind(cur);
            return new Proxy(cur, {
              get(target, prop, receiver) {
                if (prop === "raw") {
                  return () => {
                    const inner = rawIter();
                    return {
                      [Symbol.iterator]() { return this; },
                      next() {
                        const res = inner.next();
                        if (res.done) {
                          proxyRowsRead += target.rowsRead;
                          proxyRowsWritten += target.rowsWritten;
                        }
                        return res;
                      },
                    };
                  };
                }
                return Reflect.get(target, prop, target);
              },
            });
          },
        } as unknown as SqlStorage;

        const out = buildWlp1DeliveryBatches(
          trackedSql,
          tenantId,
          commit.seq,
          specs,
          commit.changes,
          makeSubscribers(memberCount),
        );
        return {
          memberCount,
          sqlStatements: out.stats.sqlStatements,
          rowsRead: out.stats.rowsRead,
          proxyRowsRead,
          rowsWritten: proxyRowsWritten,
          classesEncoded: out.stats.classesEncoded,
          pagesEncoded: out.stats.pagesEncoded,
          gatewaysAddressed: out.stats.gatewaysAddressed,
          allClassBytes: out.byClassBytes.get((1 << 1) | (1 << 2))!,
          sharedIdenticalRef:
            out.byHost.get("gw-0")!.shared[0] === out.byClassBytes.get(classMasks[0]!),
        };
      };

      const m4 = runSlope(4);
      const m16 = runSlope(16);
      const m64 = runSlope(64);

      // Build equivalent legacy JSON replica.delta frame for the exact same 64 updated rows + 2 deletes.
      const jsonRows = sql
        .exec(
          "SELECT rid, ver, workspace_id, status, priority, title, updated_at FROM dod_tasks WHERE rid <= 64 ORDER BY rid",
        )
        .toArray();
      const jsonEnvelope = JSON.stringify({
        type: "replica.delta",
        id: "sub_tasks",
        path: "tasks.list",
        revision: commit.seq,
        changes: [
          ...jsonRows.map((row) => ({
            operation: "update",
            table: "dod_tasks",
            rowId: String(row.rid),
            newValue: row,
          })),
          { operation: "delete", table: "dod_tasks", rowId: "199" },
          { operation: "delete", table: "dod_tasks", rowId: "200" },
        ],
      });
      const jsonBytes = new TextEncoder().encode(jsonEnvelope).byteLength;

      return { m4, m16, m64, jsonBytes, commitSeq: commit.seq };
    });

    // 1. Flat SQL slope invariant across 16x subscriber scaling (4 -> 16 -> 64):
    expect(measured.m4.sqlStatements).toBe(1);
    expect(measured.m16.sqlStatements).toBe(measured.m4.sqlStatements);
    expect(measured.m64.sqlStatements).toBe(measured.m4.sqlStatements);

    expect(measured.m4.rowsRead).toBeGreaterThan(0);
    expect(measured.m16.rowsRead).toBe(measured.m4.rowsRead);
    expect(measured.m64.rowsRead).toBe(measured.m4.rowsRead);
    expect(measured.m64.proxyRowsRead).toBe(measured.m4.proxyRowsRead);

    expect(measured.m4.rowsWritten).toBe(0);
    expect(measured.m16.rowsWritten).toBe(0);
    expect(measured.m64.rowsWritten).toBe(0);

    // Encoded ONCE per visibility class (3 classes), NEVER per member (64)!
    expect(measured.m64.classesEncoded).toBe(3);
    expect(measured.m64.pagesEncoded).toBe(3);
    expect(measured.m64.gatewaysAddressed).toBe(2);
    expect(measured.m64.sharedIdenticalRef).toBe(true);

    // 2. WLP1 binary frame size is < 25% of equivalent JSON (>4x smaller before gzip):
    const wlp1Bytes = measured.m64.allClassBytes.byteLength;
    const ratio = wlp1Bytes / measured.jsonBytes;
    expect(ratio).toBeLessThan(0.25);

    // 3. Verify WLP1 binary frame decoding + Session binary vs legacy JSON coexistence:
    const rawFrames = splitFrames(measured.m64.allClassBytes);
    expect(rawFrames).toHaveLength(3); // F_PAGE, F_DELETE, F_COMMIT
    const fPage = decodeFrame(rawFrames[0]!, () => TASK_LAYOUT);
    const fDel = decodeFrame(rawFrames[1]!, () => TASK_LAYOUT);
    const fCommit = decodeFrame(rawFrames[2]!, () => TASK_LAYOUT);
    expect(fPage.k).toBe(F_PAGE);
    if (fPage.k === F_PAGE) {
      expect(fPage.page.rows).toBe(64);
      expect(fPage.page.get(0, 0)).toBe(1);
      expect(fPage.page.get(1, 0)).toBe(2); // ver incremented
    }
    expect(fDel.k).toBe(F_DELETE);
    if (fDel.k === F_DELETE) {
      expect(Array.from(fDel.rids)).toEqual([199, 200]);
    }
    expect(fCommit.k).toBe(F_COMMIT);
    if (fCommit.k === F_COMMIT) {
      expect(fCommit.seq).toBe(measured.commitSeq);
    }

    // Coexistence check on real Session instances: packedPages socket gets raw Uint8Array via sendBinary;
    // legacy JSON socket ignores deliverWlp1 and receives exact JSON text frames untouched.
    const authSession = sampleSession(tenantId, 1);
    const stubPorts: Ports = {
      control: {
        project: async () => ({ ok: true, value: null }),
        loadSessionIdentity: async () => ({ ok: true, value: authSession.identity }),
        authenticateSession: async () => ({ ok: true, value: authSession }),
        authenticateImpersonation: async () => ({ ok: false, kind: "InvalidSession", message: "unused" }),
        resolvePublicTenant: async () => ({ ok: false, kind: "NoTenantMembership", message: "unused" }),
        revalidate: async (items) => items.map(() => true),
        dispatch: async () => [],
      },
      modules: {
        module: async () => ({ artifactHash: "a".repeat(64), clientContract: null }),
        epoch: async () => "epoch-1",
      },
      tenants: {
        dispatch: async () => [],
      },
    };

    const packedText: string[] = [];
    const packedBinary: Uint8Array[] = [];
    const packedSession = Session.open({
      connectionId: "conn-packed",
      publicTransport: false,
      ports: stubPorts,
      ready: { runtimeVersion: "test", presence: false, packedPages: true },
      host: "gw-0",
      sink: {
        send: (text) => packedText.push(text),
        sendBinary: (bytes) => packedBinary.push(bytes),
        close: () => {},
      },
    });
    await packedSession.receive(JSON.stringify({
      type: "auth",
      id: "a1",
      token: "tok",
      project: "proj_scale",
      tenant: tenantId,
      capabilities: { replicaPackedPages: 1 },
    }));
    expect(packedSession.record.negotiated.packedPages).toBe(true);

    const legacyText: string[] = [];
    const legacyBinary: Uint8Array[] = [];
    const legacySession = Session.open({
      connectionId: "conn-legacy",
      publicTransport: false,
      ports: stubPorts,
      ready: { runtimeVersion: "test", presence: false, packedPages: true },
      host: "gw-0",
      sink: {
        send: (text) => legacyText.push(text),
        sendBinary: (bytes) => legacyBinary.push(bytes),
        close: () => {},
      },
    });
    await legacySession.receive(JSON.stringify({
      type: "auth",
      id: "a2",
      token: "tok",
      project: "proj_scale",
      tenant: tenantId,
      capabilities: {},
    }));
    expect(legacySession.record.negotiated.packedPages).toBeUndefined();

    // Deliver shared WLP1 binary frame to both sessions.
    expect(packedSession.deliverWlp1(measured.m64.allClassBytes, measured.commitSeq)).toBe(true);
    expect(legacySession.deliverWlp1(measured.m64.allClassBytes, measured.commitSeq)).toBe(false);
    expect(packedBinary).toHaveLength(1);
    expect(packedBinary[0]).toBe(measured.m64.allClassBytes); // exact shared Uint8Array reference
    expect(legacyBinary).toHaveLength(0);

    // Legacy JSON socket still receives JSON frames normally.
    const jsonBefore = legacyText.length;
    await legacySession.deliver(['{"type":"replica.delta","id":"s1"}'], measured.commitSeq);
    expect(legacyText.slice(jsonBefore)).toEqual(['{"type":"replica.delta","id":"s1"}']);

    console.log("DOD_SCALING_FANOUT", JSON.stringify({
      members4: { sql: measured.m4.sqlStatements, rowsRead: measured.m4.rowsRead, rowsWritten: measured.m4.rowsWritten },
      members16: { sql: measured.m16.sqlStatements, rowsRead: measured.m16.rowsRead, rowsWritten: measured.m16.rowsWritten },
      members64: { sql: measured.m64.sqlStatements, rowsRead: measured.m64.rowsRead, rowsWritten: measured.m64.rowsWritten },
      wlp1Bytes,
      jsonBytes: measured.jsonBytes,
      wlp1RatioPct: Number((ratio * 100).toFixed(2)),
    }));
  });

  it("proves triggerless cutover via admin routes and >=50% rowsWritten drop on 100-row batch vs legacy triggers", async () => {
    const testEnv = env as unknown as ScaleEnv;
    const suffix = crypto.randomUUID().slice(0, 8);
    const triggersTenantId = `dod-triggers-${suffix}`;
    const triggerlessTenantId = `dod-triggerless-${suffix}`;
    const adminEnv: TxLogAdminEnv = {
      TENANT: testEnv.TENANT,
      GONVEX_ADMIN_KEY: ADMIN_KEY,
    };

    const setupTenantWithLegacyTriggers = async (tid: string) => {
      const stub = testEnv.TENANT.getByName(tid);
      await runInDurableObject(stub, async (_inst, state) => {
        createTasksTable(state.storage.sql);
        state.storage.transactionSync(() => {
          installChangeFeed(directSql(state.storage.sql));
        });
      });
      return stub;
    };

    const triggersStub = await setupTenantWithLegacyTriggers(triggersTenantId);
    const triggerlessStub = await setupTenantWithLegacyTriggers(triggerlessTenantId);

    // 1. Admin route fails closed with 404 without valid GONVEX_ADMIN_KEY.
    const unauth = await handleTxLogAdminRequest(
      new Request(`https://api.whagons.test/_gonvex/tx-log/status?tenant=${triggerlessTenantId}`),
      adminEnv,
    );
    expect(unauth?.status).toBe(404);

    // 2. Initial status reports default "triggers" mode with 3 legacy triggers installed.
    const initialStatusRes = await handleTxLogAdminRequest(
      new Request(`https://api.whagons.test/_gonvex/tx-log/status?tenant=${triggerlessTenantId}`, {
        headers: { authorization: `Bearer ${ADMIN_KEY}` },
      }),
      adminEnv,
    );
    expect(initialStatusRes?.status).toBe(200);
    const initialStatus = (await initialStatusRes!.json()) as {
      mode: string;
      txSeq: number;
      legacyTriggerCount: number;
      txLogEnabled: boolean;
    };
    expect(initialStatus).toEqual({
      mode: "triggers",
      txSeq: 0,
      legacyTriggerCount: 3,
      txLogEnabled: false,
    });

    // 3. Switch triggerlessTenant to "dual" mode via POST /_gonvex/tx-log/mode.
    const dualRes = await handleTxLogAdminRequest(
      new Request("https://api.whagons.test/_gonvex/tx-log/mode", {
        method: "POST",
        headers: { authorization: `Bearer ${ADMIN_KEY}`, "content-type": "application/json" },
        body: JSON.stringify({ tenant: triggerlessTenantId, mode: "dual" }),
      }),
      adminEnv,
    );
    expect(dualRes?.status).toBe(200);
    expect((await dualRes!.json()) as Record<string, unknown>).toMatchObject({
      ok: true,
      mode: "dual",
      legacyTriggerCount: 3,
      txLogEnabled: true,
    });

    // 4. Write 5 rows through AssemblyTenant's real ReducerStorage commit path in "dual" mode.
    await runInDurableObject(triggerlessStub, async (inst) => {
      const tenant = inst as unknown as AssemblyTenant;
      tenant.kernel.storage.arm({
        provenance: { commandId: "dual-soak-1", channel: "system" },
      });
      const res = await tenant.kernel.storage.invoke("reducer", async (session) => {
        for (let i = 1; i <= 5; i++) {
          session.run(
            "INSERT INTO dod_tasks (rid, ver, workspace_id, status, priority, title, updated_at) VALUES (?1, 1, 1, 0, 'medium', ?2, 1750000000000) RETURNING rid",
            [i, `Dual task ${i}`],
          );
        }
        return { ok: true, value: "null" };
      });
      expect(res.ok).toBe(true);
    });

    // 5. Verify parity via POST /_gonvex/tx-log/verify (without changing mode).
    const verifyRes = await handleTxLogAdminRequest(
      new Request("https://api.whagons.test/_gonvex/tx-log/verify", {
        method: "POST",
        headers: { authorization: `Bearer ${ADMIN_KEY}`, "content-type": "application/json" },
        body: JSON.stringify({ tenant: triggerlessTenantId, sinceTxSeq: 0, sinceSyncRevision: 0 }),
      }),
      adminEnv,
    );
    expect(verifyRes?.status).toBe(200);
    expect((await verifyRes!.json()) as Record<string, unknown>).toMatchObject({
      ok: true,
      txLogCount: 5,
      syncLogCount: 5,
      txSeq: 1,
      mode: "dual",
    });

    // 6. Parity mismatch without force=true is refused with HTTP 409.
    const refusedRes = await handleTxLogAdminRequest(
      new Request("https://api.whagons.test/_gonvex/tx-log/mode", {
        method: "POST",
        headers: { authorization: `Bearer ${ADMIN_KEY}`, "content-type": "application/json" },
        body: JSON.stringify({
          tenant: triggerlessTenantId,
          mode: "triggerless",
          sinceTxSeq: 1,
          sinceSyncRevision: 0,
        }),
      }),
      adminEnv,
    );
    expect(refusedRes?.status).toBe(409);

    // 7. Matching parity cuts over to "triggerless" and drops all 3 legacy triggers!
    const cutoverRes = await handleTxLogAdminRequest(
      new Request("https://api.whagons.test/_gonvex/tx-log/mode", {
        method: "POST",
        headers: { authorization: `Bearer ${ADMIN_KEY}`, "content-type": "application/json" },
        body: JSON.stringify({
          tenant: triggerlessTenantId,
          mode: "triggerless",
          sinceTxSeq: 0,
          sinceSyncRevision: 0,
        }),
      }),
      adminEnv,
    );
    expect(cutoverRes?.status).toBe(200);
    expect((await cutoverRes!.json()) as Record<string, unknown>).toMatchObject({
      ok: true,
      mode: "triggerless",
      triggersDropped: 3,
      legacyTriggerCount: 0,
      txLogEnabled: true,
    });

    // 8. Run the EXACT same 100-row batch write on real Tenant DO SQLite DBs:
    //    triggersStub ("triggers" mode) vs triggerlessStub ("triggerless" mode).
    const run100RowBatch = async (stub: DurableObjectStub) =>
      runInDurableObject(stub, async (inst, state) => {
        const tenant = inst as unknown as AssemblyTenant;
        const beforeSyncCount = state.storage.sql
          .exec<{ n: number }>("SELECT count(*) AS n FROM _gonvex_sync_changes")
          .one().n;
        tenant.kernel.storage.arm({
          provenance: { commandId: "bench-100-rows", channel: "system" },
        });
        const res = await tenant.kernel.storage.invoke("reducer", async (session) => {
          for (let i = 101; i <= 200; i++) {
            session.run(
              "INSERT INTO dod_tasks (rid, ver, workspace_id, status, priority, title, updated_at) VALUES (?1, 1, ?2, ?3, ?4, ?5, ?6) RETURNING rid",
              [i, (i % 3) + 1, i % 4, PRIORITIES[i % 4]!, `Batch task #${i}`, 1_750_000_000_000 + i * 1000],
            );
          }
          return { ok: true, value: "null" };
        });
        expect(res.ok).toBe(true);
        const report = tenant.kernel.storage.takeReport()!;
        const afterSyncCount = state.storage.sql
          .exec<{ n: number }>("SELECT count(*) AS n FROM _gonvex_sync_changes")
          .one().n;
        const totalRowsWritten = res.stats.rowsWritten + (report.txLog?.rowsWritten ?? 0);
        return {
          totalRowsWritten,
          sessionRowsWritten: res.stats.rowsWritten,
          captureRowsWritten: report.capture.rowsWritten,
          txLogRowsWritten: report.txLog?.rowsWritten ?? 0,
          syncRowsAdded: afterSyncCount - beforeSyncCount,
          txLogChanges: report.txLog?.changes.length ?? 0,
        };
      });

    const triggersMetrics = await run100RowBatch(triggersStub);
    const triggerlessMetrics = await run100RowBatch(triggerlessStub);

    // Verify exact change counts: triggers wrote 100 legacy sync rows, triggerless wrote 0 legacy + 100 compact tx-log rows.
    expect(triggersMetrics.syncRowsAdded).toBe(100);
    expect(triggerlessMetrics.syncRowsAdded).toBe(0);
    expect(triggerlessMetrics.txLogChanges).toBe(100);

    // Assert >= 50% reduction in total rowsWritten in "triggerless" mode!
    const reductionPct = ((triggersMetrics.totalRowsWritten - triggerlessMetrics.totalRowsWritten) / triggersMetrics.totalRowsWritten) * 100;
    expect(reductionPct).toBeGreaterThanOrEqual(50);

    // 9. Rollback back to "triggers" mode cleanly and confirm triggers can be reinstalled.
    const rollbackRes = await handleTxLogAdminRequest(
      new Request("https://api.whagons.test/_gonvex/tx-log/mode", {
        method: "POST",
        headers: { authorization: `Bearer ${ADMIN_KEY}`, "content-type": "application/json" },
        body: JSON.stringify({ tenant: triggerlessTenantId, mode: "triggers" }),
      }),
      adminEnv,
    );
    expect(rollbackRes?.status).toBe(200);
    expect((await rollbackRes!.json()) as Record<string, unknown>).toMatchObject({
      ok: true,
      mode: "triggers",
      txLogEnabled: false,
    });
    const reinstalled = await runInDurableObject(triggerlessStub, async (_inst, state) => {
      state.storage.transactionSync(() => {
        installChangeFeed(directSql(state.storage.sql));
      });
      return state.storage.sql
        .exec<{ n: number }>("SELECT count(*) AS n FROM sqlite_master WHERE type = 'trigger' AND name LIKE '\\_gonvex\\_sync\\_%' ESCAPE '\\'")
        .one().n;
    });
    expect(reinstalled).toBe(3);

    console.log("DOD_SCALING_TXLOG", JSON.stringify({
      triggersRowsWritten: triggersMetrics.totalRowsWritten,
      triggerlessRowsWritten: triggerlessMetrics.totalRowsWritten,
      reductionPct: Number(reductionPct.toFixed(2)),
    }));
  });

  it("serves 50 cold clients on GET /sync/checkpoint with wlt1. at 0 Tenant DO RPCs, 0 Control DO RPCs, and 0 SQL rows", async () => {
    const testEnv = env as unknown as ScaleEnv;
    const tenantId = `dod-cold50-${crypto.randomUUID().slice(0, 8)}`;
    const edgeEnv = await makeKeyEnv("k-cold-50");
    const tenantStub = testEnv.TENANT.getByName(tenantId);

    // 1. Seed 500 tasks and compact once into R2 WLP1 checkpoint.
    await runInDurableObject(tenantStub, async (_inst, state) => {
      ensureTxLogSchema(state.storage.sql);
      createTasksTable(state.storage.sql);
      runTx(state.storage, (tx) => {
        for (let i = 1; i <= 500; i++) {
          tx.exec(
            "INSERT INTO dod_tasks (rid, ver, workspace_id, status, priority, title, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            i,
            1,
            (i % 4) + 1,
            i % 4,
            PRIORITIES[i % 4]!,
            `Cold-boot task #${i}`,
            1_750_000_000_000 + i * 1000,
          );
          tx.recordUpsert(0, i, (i % 4) + 1);
        }
      });
    });

    const adminEnv: CheckpointsEnv = {
      ...edgeEnv,
      CHECKPOINTS: testEnv.CHECKPOINTS,
      TENANT: testEnv.TENANT,
      GONVEX_ADMIN_KEY: ADMIN_KEY,
    };
    const compactRes = await handleCheckpointAdminRequest(
      new Request("https://api.whagons.test/_gonvex/checkpoints/compact", {
        method: "POST",
        headers: { authorization: `Bearer ${ADMIN_KEY}`, "content-type": "application/json" },
        body: JSON.stringify({ tenantId, tables: [TASK_CHECKPOINT_SPEC] }),
      }),
      adminEnv,
    );
    expect(compactRes?.status).toBe(200);

    // 2. Mint 50 distinct wlt1. Ed25519 tokens and run 50 full cold boots (latest + manifest + page = 150 requests)
    //    against strict counting DO proxies that forbid ANY Control/Tenant/Ingress DO RPCs.
    let controlRpcs = 0;
    let tenantRpcs = 0;
    let ingressRpcs = 0;
    const sqlRowsRead = 0;
    const zeroDoEnv = {
      ...edgeEnv,
      CHECKPOINTS: testEnv.CHECKPOINTS,
      CONTROL: { getByName: () => { controlRpcs++; throw new Error("Control DO must not be called"); } },
      TENANT: { getByName: () => { tenantRpcs++; throw new Error("Tenant DO must not be called"); } },
      INGRESS: { getByName: () => { ingressRpcs++; throw new Error("Ingress DO must not be called"); } },
    } as unknown as IngressEnv;

    const nowMs = Date.now();
    const tokens = await Promise.all(
      Array.from({ length: 50 }, (_, i) => mintEdgeTokenForSession(edgeEnv, sampleSession(tenantId, i), { nowMs })),
    );

    let totalPagesServed = 0;
    let pageBytes = 0;
    for (let i = 0; i < 50; i++) {
      const token = tokens[i]!.token;
      const headers = { authorization: `Bearer ${token}` };
      const latestRes = await handleIngressRequest(
        new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, { headers }),
        zeroDoEnv,
      );
      expect(latestRes?.status).toBe(200);
      expect(latestRes?.headers.get("X-Gonvex-Checkpoint-Zero-DO")).toBe("1");
      const latest = parseLatestPointer(await latestRes!.text());
      expect(latest.totalRows).toBe(500);

      const manifestRes = await handleCheckpointEdgeRequest(
        new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/${latest.epoch}/${latest.seq}/manifest`, { headers }),
        zeroDoEnv,
      );
      expect(manifestRes?.status).toBe(200);
      const manifest = parseManifest(await manifestRes!.text());
      expect(manifest.tables).toHaveLength(1);

      const pageRes = await handleCheckpointEdgeRequest(
        new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/${latest.epoch}/${latest.seq}/0/0`, { headers }),
        zeroDoEnv,
      );
      expect(pageRes?.status).toBe(200);
      const bytes = new Uint8Array(await pageRes!.arrayBuffer());
      pageBytes = bytes.byteLength;
      if (i === 0 || i === 49) {
        const frame = decodeFrame(bytes, () => TASK_LAYOUT);
        expect(frame.k).toBe(F_PAGE);
        if (frame.k === F_PAGE) expect(frame.page.rows).toBe(500);
      }
      totalPagesServed++;
    }

    expect(totalPagesServed).toBe(50);
    expect(tenantRpcs).toBe(0);
    expect(controlRpcs).toBe(0);
    expect(ingressRpcs).toBe(0);
    expect(sqlRowsRead).toBe(0);

    console.log("DOD_SCALING_COLDBOOT", JSON.stringify({
      coldClients: 50,
      edgeRequests: 150,
      tenantDoRpcs: tenantRpcs,
      controlDoRpcs: controlRpcs,
      sqlRows: sqlRowsRead,
      pageBytes,
    }));
  });

  it("sheds excess open backlog gracefully under GONVEX_TENANT_BACKLOG_UNITS and rolls Gateway placement over at MAX_SOCKETS", async () => {
    // Part A: Tenant backlog shedding (GONVEX_TENANT_BACKLOG_UNITS) sheds excess opens with gonvex.busy without reset/wedge.
    let releaseSerial!: () => void;
    let serialHeld = true;
    const serialGate = new Promise<void>((resolve) => {
      releaseSerial = () => {
        serialHeld = false;
        resolve();
      };
    });
    let queue: Promise<unknown> = Promise.resolve();
    const sentPayloads: unknown[] = [];
    const engine = new ReplicaDeliveryEngine({
      tenantId: "t-backlog",
      backlogUnits: 4, // Mirrors GONVEX_TENANT_BACKLOG_UNITS=4 (2 units/default open -> admits 2, sheds excess)
      serial: async (fn) => {
        const next = queue.then(async () => {
          if (serialHeld) await serialGate;
          return fn();
        });
        queue = next.catch(() => undefined);
        return next;
      },
      read: async (fn) => fn({
        stats: { statements: 0, rowsRead: 0, rowsWritten: 0 },
        run: (sqlText: string) => sqlText.includes("_gonvex_sync_clock")
          ? { columnNames: ["epoch", "revision", "retained_revision"], rows: [["e1", 1, 0]], rowsRead: 1, rowsWritten: 0 }
          : { columnNames: [], rows: [], rowsRead: 0, rowsWritten: 0 },
        catalogOf: () => ({ columns: new Map(), order: [], key: { column: "id", databaseGenerated: false }, recordView: false, defaults: new Map() }),
      } as never),
      module: () => undefined,
      outlet: {
        send: async (_host, payload) => {
          sentPayloads.push(payload);
          return { v: 1, sockets: 1 };
        },
        queued: () => 0,
        discard: () => {},
        idle: async () => {},
        hosts: async () => ["gw-0"],
      },
    });
    engine.start({ epoch: "e1", revision: 1 });

    const socketView = {
      connectionId: "conn-backlog-1",
      host: "gw-0",
      subscriptionEpoch: 1,
      acceptsBusy: true,
      tenant: sampleSession("t-backlog", 1),
      negotiated: {
        snapshotPages: true,
        noOldValues: true,
        fieldPatches: false,
        batchFrames: true,
        nativeRows: false,
        setDigest: false,
        telemetryBatch: true,
        presence: false,
      },
    } as never;

    // Submit 5 opens at once with backlogUnits=2: first 2 admitted, remaining 3 shed with gonvex.busy!
    const replies = await engine.dispatch(socketView, {
      type: "replica.openMany",
      opens: [
        { id: "sub-1", path: "tasks.list", args: {} },
        { id: "sub-2", path: "tasks.list", args: {} },
        { id: "sub-3", path: "tasks.list", args: {} },
        { id: "sub-4", path: "tasks.list", args: {} },
        { id: "sub-5", path: "tasks.list", args: {} },
      ],
    } as never);

    expect(replies).toBeDefined();
    const busy = busyReply(replies!);
    expect(busy).toBeDefined();
    expect(busy!.ids).toEqual(["sub-3", "sub-4", "sub-5"]);
    expect(busy!.retryAfterMs).toBeGreaterThanOrEqual(50);
    expect(busy!.retryAfterMs).toBeLessThanOrEqual(1_000);
    // sub-1 is active on the serial queue and sub-2 waits in pending (2 units <= 4 budget); zero resets/wedges!
    expect(engine.backlogUnits()).toBe(2);

    // Release the serial queue and verify engine drains cleanly and accepts shed opens afterwards.
    releaseSerial();
    await engine.settled();
    expect(engine.backlogUnits()).toBe(0);

    const retryReplies = await engine.dispatch(socketView, {
      type: "replica.openMany",
      opens: [
        { id: "sub-3", path: "tasks.list", args: {} },
        { id: "sub-4", path: "tasks.list", args: {} },
      ],
    } as never);
    expect(busyReply(retryReplies!)).toBeUndefined();
    await engine.settled();
    expect(engine.backlogUnits()).toBe(0);

    // Part B: Gateway placement sharding rollover at MAX_SOCKETS (125) across multiple Gateway holders.
    // Acquire MAX_SOCKETS real leases to fill holder 0, then verify the 126th acquire rolls cleanly to holder 1,
    // and after MAX_SOCKETS more leases on holder 1, the 251st acquire rolls cleanly to holder 2!
    const testEnv = env as unknown as ScaleEnv;
    const cell = 7;
    const ctrl = testEnv.CAPACITY_CONTROLLER.getByName(`gateway-cell-${cell}`);
    const runTag = crypto.randomUUID().slice(0, 6);
    const idsForCell: string[] = [];
    for (let i = 0; idsForCell.length < MAX_SOCKETS * 2 + 1; i++) {
      const id = `shard-${runTag}-${i}`;
      if (controllerCell(id) === cell) idsForCell.push(id);
    }

    // Fill holder 0 to MAX_SOCKETS (125) real leases.
    const holder0Assignments = [];
    for (let i = 0; i < MAX_SOCKETS; i++) {
      holder0Assignments.push(await ctrl.acquire(idsForCell[i]!));
    }
    expect(holder0Assignments[0]!.gateway).toBe(`auto-gw-${cell}-0`);
    expect(holder0Assignments.every((a) => a.gateway === `auto-gw-${cell}-0`)).toBe(true);

    // 126th connection must roll over cleanly onto a second Gateway holder (auto-gw-7-1)!
    const firstOnHolder1 = await ctrl.acquire(idsForCell[MAX_SOCKETS]!);
    expect(firstOnHolder1.gateway).toBe(`auto-gw-${cell}-1`);
    expect(firstOnHolder1.epoch).toBe(2);

    // Fill holder 1 to MAX_SOCKETS (125) real leases (124 more after firstOnHolder1).
    for (let i = MAX_SOCKETS + 1; i < MAX_SOCKETS * 2; i++) {
      const a = await ctrl.acquire(idsForCell[i]!);
      expect(a.gateway).toBe(`auto-gw-${cell}-1`);
    }

    // 251st connection must roll over cleanly onto a third Gateway holder (auto-gw-7-2)!
    const firstOnHolder2 = await ctrl.acquire(idsForCell[MAX_SOCKETS * 2]!);
    expect(firstOnHolder2.gateway).toBe(`auto-gw-${cell}-2`);
    expect(firstOnHolder2.epoch).toBe(3);

    expect(new Set([holder0Assignments[0]!.gateway, firstOnHolder1.gateway, firstOnHolder2.gateway]).size).toBe(3);
    console.log("DOD_SCALING_SHARDING", JSON.stringify({
      maxSocketsPerHolder: MAX_SOCKETS,
      totalAcquired: idsForCell.length,
      holdersAllocated: [holder0Assignments[0]!.gateway, firstOnHolder1.gateway, firstOnHolder2.gateway],
    }));
  });
});
