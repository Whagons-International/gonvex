// Workerd integration tests for Phase 2c + Phase 3 DOD wiring:
//   1. Stateless Ed25519 Edge Auth (Control mint -> Edge Worker / Ingress / Gateway verify with 0 Control DO RPCs)
//   2. Immutable R2 WLP1 Base Checkpoints (AssemblyTenant compaction -> Edge GET /sync/checkpoint with 0 Tenant DO wakes)
//   3. Opt-in alarm compaction & strict backward compatibility when flags/bindings are absent.

import { env, runInDurableObject } from "cloudflare:test";
import { afterEach, describe, expect, it } from "vitest";
import {
  F_PAGE,
  decodeFrame,
  layoutFromCols,
  type PageCol,
} from "../../codec/index";
import {
  exportPrivateKeyBase64Url,
  exportPublicKeyBase64Url,
  generateEdgeSigningKey,
  mintSessionToken,
} from "../../edge-auth/index";
import {
  parseLatestPointer,
  parseManifest,
  type CheckpointTableSpec,
} from "../../checkpoint/index";
import { ensureTxLogSchema, runTx } from "../../tx-log/index";
import {
  EDGE_CLAIMS_HEADER,
  mintEdgeTokenForSession,
  parseEdgeClaimsHeader,
  resetEdgeAuthCache,
  type EdgeAuthEnv,
} from "../edge-auth";
import {
  handleCheckpointAdminRequest,
  handleCheckpointEdgeRequest,
  type CheckpointsEnv,
} from "../checkpoints";
import { assemblyPorts, type AssemblyGatewayEnv } from "../gateway";
import { handleWebSocketUpgrade, type WebSocketRouteEnv } from "../../session/router";
import { UPGRADE_HEADERS } from "../../session/placement/gateway";
import { handleIngressRequest, type IngressEnv } from "../../../router/ingress/routes";
import type { TenantSession } from "../../session/ports";

const ADMIN_KEY = "test-dod-admin-key";

const TASK_COLS: readonly PageCol[] = [
  { id: 1, k: "r" }, // workspace_id
  { id: 2, k: "i" }, // status
  { id: 3, k: "d" }, // priority
  { id: 4, k: "x" }, // title
  { id: 5, k: "t" }, // updated_at
];

const TASK_TABLE_SPEC: CheckpointTableSpec = {
  tbl: 0,
  tableName: "dod_tasks",
  selectColumnsSql: "rid, ver, workspace_id, status, priority, title, updated_at",
  cols: TASK_COLS,
};

const TASK_LAYOUT = layoutFromCols(0, TASK_COLS);
const PRIORITIES = ["low", "medium", "high", "urgent"] as const;

type TestEnv = typeof env & {
  CHECKPOINTS: R2Bucket;
  TENANT: DurableObjectNamespace<import("../tenant").AssemblyTenant>;
};

afterEach(() => {
  resetEdgeAuthCache();
});

async function makeKeyEnv(kid = "edge-k1"): Promise<{
  kid: string;
  privateKeyB64: string;
  publicKeyB64: string;
  edgeEnv: EdgeAuthEnv;
}> {
  const pair = await generateEdgeSigningKey(kid);
  const privateKeyB64 = await exportPrivateKeyBase64Url(pair.privateKey);
  const publicKeyB64 = await exportPublicKeyBase64Url(pair.publicKey);
  return {
    kid,
    privateKeyB64,
    publicKeyB64,
    edgeEnv: {
      GONVEX_EDGE_AUTH_KID: kid,
      GONVEX_EDGE_AUTH_PRIVATE_KEY: privateKeyB64,
      GONVEX_EDGE_AUTH_PUBLIC_KEYS: `${kid}:${publicKeyB64}`,
    },
  };
}

function sampleSession(tenantId: string, overrides?: Partial<{ projectId: string; accountId: string; memberId: string; role: string; membershipRev: number }>): TenantSession {
  const projectId = overrides?.projectId ?? "proj_dod";
  const accountId = overrides?.accountId ?? "acct_1";
  const memberId = overrides?.memberId ?? "mem_1";
  return {
    identity: {
      projectId,
      account: { id: accountId, email: "a@example.test", emailVerified: true, name: "Alice", avatarUrl: "", provider: "password" },
    },
    route: { projectId, tenantId, databaseUrl: `do://tenant/${tenantId}` },
    member: {
      id: memberId,
      accountId,
      status: "active",
      displayName: "Alice",
      avatarUrl: "",
      role: overrides?.role ?? "admin",
      permissions: { tasks: "write", admin: true },
      membershipRevision: overrides?.membershipRev ?? 2,
    },
    admissionRevision: 10,
    delegation: null,
    developerSession: null,
    anonymous: false,
  };
}

describe("DOD Phase 2c + Phase 3 wiring (Edge Auth + R2 WLP1 Checkpoints)", () => {
  it("compacts a real AssemblyTenant DO into R2 WLP1 checkpoints and serves cold boot with 0 Control DO and 0 Tenant DO calls", async () => {
    const testEnv = env as unknown as TestEnv;
    const tenantId = "dod-tenant-alpha";
    const { edgeEnv } = await makeKeyEnv("k-cp-1");
    const tenantStub = testEnv.TENANT.getByName(tenantId);

    // 1. Seed 500 tasks inside the real AssemblyTenant DO SQLite database.
    const seedStats = await runInDurableObject(tenantStub, async (_instance, state) => {
      ensureTxLogSchema(state.storage.sql);
      state.storage.sql.exec(`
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
      const committed = runTx(state.storage, (tx) => {
        for (let i = 1; i <= 500; i++) {
          tx.exec(
            "INSERT INTO dod_tasks (rid, ver, workspace_id, status, priority, title, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            i,
            1,
            (i % 3) + 1,
            i % 4,
            PRIORITIES[i % 4]!,
            `Task #${i} inspect pump`,
            1_700_000_000_000 + i * 1000,
          );
          tx.recordUpsert(0, i, (i % 3) + 1);
        }
      });
      return committed;
    });
    expect(seedStats.seq).toBe(1);
    expect(seedStats.rowsWritten).toBeGreaterThan(0);

    // 2. Trigger compaction via admin operator route POST /_gonvex/checkpoints/compact
    const adminEnv: CheckpointsEnv = {
      ...edgeEnv,
      CHECKPOINTS: testEnv.CHECKPOINTS,
      TENANT: testEnv.TENANT,
      GONVEX_ADMIN_KEY: ADMIN_KEY,
    };

    // Unauthenticated operator request fails closed with 404.
    const unauthAdmin = await handleCheckpointAdminRequest(
      new Request("https://api.whagons.test/_gonvex/checkpoints/compact", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ tenantId }),
      }),
      adminEnv,
    );
    expect(unauthAdmin?.status).toBe(404);

    // Authorized operator compaction runs on the real AssemblyTenant DO and uploads WLP1 pages to real R2.
    const compactResp = await handleCheckpointAdminRequest(
      new Request("https://api.whagons.test/_gonvex/checkpoints/compact", {
        method: "POST",
        headers: {
          authorization: `Bearer ${ADMIN_KEY}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ tenantId, tables: [TASK_TABLE_SPEC] }),
      }),
      adminEnv,
    );
    expect(compactResp?.status).toBe(200);
    const report = (await compactResp!.json()) as {
      skipped: boolean;
      epoch: number;
      seq: number;
      rowsRead: number;
      rowsWritten: number;
      pagesUploaded: number;
      bytesUploaded: number;
      tablesCompacted: number;
    };
    expect(report.skipped).toBe(false);
    expect(report.epoch).toBe(1);
    expect(report.seq).toBe(1);
    expect(report.pagesUploaded).toBe(1); // 500 rows <= 1024 PAGE_ROWS_MAX
    expect(report.tablesCompacted).toBe(1);
    expect(report.rowsRead).toBeGreaterThanOrEqual(501);
    expect(report.rowsWritten).toBe(0); // _gonvex_tx_seq already at 1, 0 SQL writes
    expect(report.bytesUploaded).toBeLessThan(22_000); // ~4x smaller than JSON

    // Second compaction without new commits skips cleanly (0 R2 uploads).
    const skipResp = await handleCheckpointAdminRequest(
      new Request("https://api.whagons.test/_gonvex/checkpoints/compact", {
        method: "POST",
        headers: {
          authorization: `Bearer ${ADMIN_KEY}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ tenantId, tables: [TASK_TABLE_SPEC] }),
      }),
      adminEnv,
    );
    expect(skipResp?.status).toBe(200);
    const skipReport = (await skipResp!.json()) as { skipped: boolean; pagesUploaded: number };
    expect(skipReport.skipped).toBe(true);
    expect(skipReport.pagesUploaded).toBe(0);

    // Status route reports persisted checkpoint state.
    const statusResp = await handleCheckpointAdminRequest(
      new Request(`https://api.whagons.test/_gonvex/checkpoints/status?tenant=${tenantId}`, {
        headers: { authorization: `Bearer ${ADMIN_KEY}` },
      }),
      adminEnv,
    );
    expect(statusResp?.status).toBe(200);
    const statusBody = (await statusResp!.json()) as { bucketBound: boolean; state: { lastSeq: number; totalRows: number } };
    expect(statusBody.bucketBound).toBe(true);
    expect(statusBody.state.lastSeq).toBe(1);
    expect(statusBody.state.totalRows).toBe(500);

    // 3. Mint Ed25519 wlt1. token for tenant-alpha and serve from Edge / Ingress with counting DO proxies!
    const nowMs = Date.now();
    const minted = await mintEdgeTokenForSession(edgeEnv, sampleSession(tenantId), { nowMs });
    expect(minted).not.toBeNull();
    expect(minted!.token.startsWith("wlt1.")).toBe(true);

    let controlCalls = 0;
    let tenantCalls = 0;
    const countingIngressEnv = {
      ...edgeEnv,
      CHECKPOINTS: testEnv.CHECKPOINTS,
      CONTROL: { getByName: () => { controlCalls++; throw new Error("Control DO must NOT be called"); } },
      TENANT: { getByName: () => { tenantCalls++; throw new Error("Tenant DO must NOT be woken"); } },
      INGRESS: { getByName: () => { throw new Error("Ingress DO must NOT be called"); } },
    } as unknown as IngressEnv;

    // 3a. GET /sync/checkpoint/:tenantId/latest (routed through handleIngressRequest -> 0 DO calls!)
    const latestRes = await handleIngressRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, {
        headers: { authorization: `Bearer ${minted!.token}` },
      }),
      countingIngressEnv,
    );
    expect(latestRes?.status).toBe(200);
    expect(latestRes?.headers.get("X-Gonvex-Checkpoint-Zero-DO")).toBe("1");
    expect(controlCalls).toBe(0);
    expect(tenantCalls).toBe(0);
    const latest = parseLatestPointer(await latestRes!.text());
    expect(latest.tenantId).toBe(tenantId);
    expect(latest.epoch).toBe(1);
    expect(latest.seq).toBe(1);
    expect(latest.totalRows).toBe(500);

    // 3b. GET /sync/checkpoint/:tenantId/:epoch/:seq/manifest
    const manifestRes = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/${latest.epoch}/${latest.seq}/manifest`, {
        headers: { authorization: `Bearer ${minted!.token}` },
      }),
      countingIngressEnv,
    );
    expect(manifestRes?.status).toBe(200);
    const manifest = parseManifest(await manifestRes!.text());
    expect(manifest.totalRows).toBe(500);
    expect(manifest.tables).toHaveLength(1);
    expect(manifest.tables[0]!.pages).toHaveLength(1);

    // 3c. GET /sync/checkpoint/:tenantId/:epoch/:seq/:tbl/:page + decode WLP1 frame!
    const pageRes = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/${latest.epoch}/${latest.seq}/0/0`, {
        headers: { authorization: `Bearer ${minted!.token}` },
      }),
      countingIngressEnv,
    );
    expect(pageRes?.status).toBe(200);
    expect(pageRes?.headers.get("X-Gonvex-Checkpoint-Zero-DO")).toBe("1");
    expect(pageRes?.headers.get("Cache-Control")).toContain("immutable");
    const etag = pageRes!.headers.get("ETag");
    expect(etag).toBeTruthy();

    const pageBytes = new Uint8Array(await pageRes!.arrayBuffer());
    const decoded = decodeFrame(pageBytes, () => TASK_LAYOUT);
    expect(decoded.k).toBe(F_PAGE);
    if (decoded.k === F_PAGE) {
      expect(decoded.page.rows).toBe(500);
      expect(decoded.page.get(0, 0)).toBe(1); // rid
      expect(decoded.page.get(5, 0)).toBe("Task #1 inspect pump");
      expect(decoded.page.get(0, 499)).toBe(500);
      expect(decoded.page.get(5, 499)).toBe("Task #500 inspect pump");
    }

    // 3d. Conditional GET returns 304 Not Modified with 0 DO calls.
    const notMod = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/${latest.epoch}/${latest.seq}/0/0`, {
        headers: { authorization: `Bearer ${minted!.token}`, "if-none-match": etag! },
      }),
      countingIngressEnv,
    );
    expect(notMod?.status).toBe(304);
    expect(controlCalls).toBe(0);
    expect(tenantCalls).toBe(0);

    // 4. Fail-closed security checks: cross-tenant (403), missing (401), legacy (401), expired (401), revoked (401)
    const otherTenantToken = await mintEdgeTokenForSession(edgeEnv, sampleSession("dod-tenant-beta"), { nowMs });
    const crossTenant = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, {
        headers: { authorization: `Bearer ${otherTenantToken!.token}` },
      }),
      countingIngressEnv,
    );
    expect(crossTenant?.status).toBe(403);

    const missingTok = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`),
      countingIngressEnv,
    );
    expect(missingTok?.status).toBe(401);

    const legacyTok = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, {
        headers: { authorization: "Bearer gvx_session_legacy_opaque" },
      }),
      countingIngressEnv,
    );
    expect(legacyTok?.status).toBe(401);

    // Expired token -> 401
    const expiredRes = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, {
        headers: { authorization: `Bearer ${minted!.token}` },
      }),
      countingIngressEnv,
      { nowSec: Math.floor(minted!.expiresAtMs / 1000) + 10 },
    );
    expect(expiredRes?.status).toBe(401);
    expect(await expiredRes!.text()).toBe("expired");

    // Revoked JTI via env -> 401
    const pair = await generateEdgeSigningKey("k-rev");
    const pubB64 = await exportPublicKeyBase64Url(pair.publicKey);
    const nowSec = Math.floor(Date.now() / 1000);
    const revToken = await mintSessionToken(pair, {
      jti: "jti-revoked-99",
      projectId: "proj_dod",
      tenantId,
      accountId: "acct_1",
      memberId: "mem_1",
      role: "admin",
      membershipRev: 1,
      permsLo: 0,
      permsHi: 0,
      anonymous: false,
      iatSec: nowSec,
      expSec: nowSec + 300,
    });
    const revokedEnv: CheckpointsEnv = {
      CHECKPOINTS: testEnv.CHECKPOINTS,
      GONVEX_EDGE_AUTH_PUBLIC_KEYS: `k-rev:${pubB64}`,
      GONVEX_EDGE_AUTH_REVOKED_JTIS: "jti-revoked-99",
    };
    const revokedRes = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, {
        headers: { authorization: `Bearer ${revToken}` },
      }),
      revokedEnv,
    );
    expect(revokedRes?.status).toBe(401);
    expect(await revokedRes!.text()).toBe("revoked");

    // Missing public keys when CHECKPOINTS is bound -> fail closed 401 (never serve unauthenticated R2!)
    const noKeysRes = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`, {
        headers: { authorization: `Bearer ${minted!.token}` },
      }),
      { CHECKPOINTS: testEnv.CHECKPOINTS },
    );
    expect(noKeysRes?.status).toBe(401);

    // Unbound CHECKPOINTS -> returns null (0 behavior change for legacy deployments!)
    const unboundRes = await handleCheckpointEdgeRequest(
      new Request(`https://api.whagons.test/sync/checkpoint/${tenantId}/latest`),
      {},
    );
    expect(unboundRes).toBeNull();
    expect(controlCalls).toBe(0);
    expect(tenantCalls).toBe(0);
  });

  it("auto-discovers ordinary SQLite tables and runs opt-in alarm compaction on a real AssemblyTenant DO", async () => {
    const testEnv = env as unknown as TestEnv;
    const tenantId = "dod-tenant-autodiscover";
    const tenantStub = testEnv.TENANT.getByName(tenantId);

    const { initialStatus, alarmReport, afterStatus } = await runInDurableObject(tenantStub, async (rawInstance, state) => {
      const instance = rawInstance as unknown as import("../tenant").AssemblyTenant;
      // Create an ordinary Gonvex-style table (no rid/ver columns) + _gonvex_sync_clock.
      state.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS work_items (
          id TEXT PRIMARY KEY,
          title TEXT NOT NULL,
          done INTEGER NOT NULL,
          created_at INTEGER NOT NULL
        )
      `);
      state.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS _gonvex_sync_clock (
          singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
          epoch TEXT NOT NULL,
          revision INTEGER NOT NULL,
          retained_revision INTEGER NOT NULL
        )
      `);
      state.storage.sql.exec("INSERT OR REPLACE INTO _gonvex_sync_clock(singleton, epoch, revision, retained_revision) VALUES (1, 'e1', 7, 0)");
      for (let i = 1; i <= 25; i++) {
        state.storage.sql.exec(
          "INSERT OR REPLACE INTO work_items (id, title, done, created_at) VALUES (?, ?, ?, ?)",
          `item_${i}`,
          `Item ${i}`,
          i % 2,
          1_700_000_000_000 + i * 100,
        );
      }

      // Disabled by default when GONVEX_CHECKPOINTS_ENABLED is not set.
      const initialStatus = await instance.operatorCheckpointStatus();

      // Enable opt-in alarm compaction in env and invoke alarm() when due.
      const mutableEnv = (instance as unknown as { env: Record<string, unknown> }).env;
      mutableEnv.GONVEX_CHECKPOINTS_ENABLED = "1";
      mutableEnv.GONVEX_CHECKPOINTS_INTERVAL_MS = "1000";
      state.storage.kv.put("dod/checkpoint-alarm-at", Date.now() - 10);
      await instance.alarm();

      const afterStatus = await instance.operatorCheckpointStatus();
      // Subsequent manual compact with force=false should skip since seq 7 was compacted by alarm.
      const alarmReport = await instance.operatorCompactCheckpoints();
      return { initialStatus, alarmReport, afterStatus };
    });

    expect(initialStatus.enabled).toBe(false);
    expect(afterStatus.enabled).toBe(true);
    expect(afterStatus.state.lastSeq).toBe(7); // bridged from _gonvex_sync_clock!
    expect(afterStatus.state.totalRows).toBe(25);
    expect(afterStatus.state.lastManifestKey).toBe(`checkpoints/${tenantId}/1/7/manifest.json`);
    expect(alarmReport.skipped).toBe(true);

    // Verify latest.json was written to real R2 by the alarm.
    const latestObj = await testEnv.CHECKPOINTS.get(`checkpoints/${tenantId}/latest.json`);
    expect(latestObj).not.toBeNull();
    const latest = parseLatestPointer(await latestObj!.text());
    expect(latest.seq).toBe(7);
    expect(latest.totalRows).toBe(25);
  });

  it("verifies wlt1. statelessly on /ws upgrade and in AssemblyGateway ports with 0 Control DO calls and fails closed on stale membership", async () => {
    const { edgeEnv } = await makeKeyEnv("k-ws-1");
    const tenantId = "dod-ws-tenant";
    const original = sampleSession(tenantId, { projectId: "proj_ws", accountId: "acct_ws", memberId: "mem_ws", membershipRev: 3 });
    const authenticatedAt = (Math.floor(Date.now() / 1000) - 30) * 1000 + 789;
    const session = { ...original, identity: { ...original.identity, authenticatedAt } };
    const minted = await mintEdgeTokenForSession(edgeEnv, session);
    expect(minted).not.toBeNull();

    // 1. Router /ws upgrade: stateless verification + spoofed header stripping + 0 Control calls.
    let gatewayFetchCount = 0;
    let capturedHeaders: Headers | null = null;
    let controlCalls = 0;
    let prewarmTenantPings = 0;

    const routerEnv = {
      ...edgeEnv,
      GATEWAY: {
        getByName: () => ({
          fetch: async (req: Request) => {
            gatewayFetchCount++;
            capturedHeaders = new Headers(req.headers);
            return new Response("ok", { status: 200 });
          },
        }),
      },
      CONTROL: {
        getByName: () => {
          controlCalls++;
          throw new Error("Control DO must NOT be called on wlt1. /ws upgrade");
        },
      },
      TENANT: {
        getByName: () => ({
          ping: async () => {
            prewarmTenantPings++;
            return Date.now();
          },
        }),
      },
    } as unknown as WebSocketRouteEnv;

    // 1a. Valid wlt1. via ?edgeToken=... passes edge verify and forwards parsed claims (stripping spoofed header).
    const okUpgrade = await handleWebSocketUpgrade(
      new Request(`https://api.whagons.test/ws?edgeToken=${encodeURIComponent(minted!.token)}`, {
        headers: {
          upgrade: "websocket",
          [EDGE_CLAIMS_HEADER]: JSON.stringify({ tenantId: "spoofed-tenant", memberId: "spoofed" }),
        },
      }),
      routerEnv,
      { waitUntil: () => {} },
    );
    expect(okUpgrade.status).toBe(200);
    expect(gatewayFetchCount).toBe(1);
    expect(controlCalls).toBe(0);
    const forwardedClaims = parseEdgeClaimsHeader(capturedHeaders!.get(EDGE_CLAIMS_HEADER));
    expect(forwardedClaims?.tenantId).toBe(tenantId);
    expect(forwardedClaims?.memberId).toBe("mem_ws");
    expect(prewarmTenantPings).toBe(1); // prewarms Tenant DO directly with 0 Control DO calls!

    // 1b. Invalid/tampered wlt1. is rejected 401 at Edge Worker with 0 Gateway DO calls and 0 Control DO calls!
    const badUpgrade = await handleWebSocketUpgrade(
      new Request("https://api.whagons.test/ws", {
        headers: {
          upgrade: "websocket",
          authorization: `Bearer ${minted!.token.slice(0, -4)}AAAA`,
        },
      }),
      routerEnv,
    );
    expect(badUpgrade.status).toBe(401);
    expect(gatewayFetchCount).toBe(1); // unchanged!
    expect(controlCalls).toBe(0);

    // 1c. Legacy request (no wlt1.) strips spoofed EDGE_CLAIMS_HEADER and falls through seamlessly.
    const legacyUpgrade = await handleWebSocketUpgrade(
      new Request("https://api.whagons.test/ws", {
        headers: {
          upgrade: "websocket",
          [EDGE_CLAIMS_HEADER]: JSON.stringify({ tenantId: "spoofed" }),
        },
      }),
      routerEnv,
    );
    expect(legacyUpgrade.status).toBe(200);
    expect(capturedHeaders!.get(UPGRADE_HEADERS.edgeClaims)).toBeNull();

    // 2. Gateway assemblyPorts(env): wlt1. auth + revalidation with 0 Control DO RPCs!
    let gwControlCalls = 0;
    let gwTenantAdmits = 0;
    let currentMemberRev = 3;
    let reauthAfter = authenticatedAt - 1;

    const gwEnv = {
      ...edgeEnv,
      CONTROL: {
        getByName: () => ({
          sessionIdentity: async () => { gwControlCalls++; throw new Error("Control must NOT be called"); },
          sessionAuthenticate: async () => { gwControlCalls++; throw new Error("Control must NOT be called"); },
          sessionRevalidate: async () => { gwControlCalls++; throw new Error("Control must NOT be called"); },
        }),
      },
      TENANT: {
        getByName: () => ({
          admit: async (accountId: string) => {
            gwTenantAdmits++;
            if (accountId !== "acct_ws") return null;
            return {
              id: "mem_ws",
              accountId: "acct_ws",
              status: "active",
              displayName: "Alice",
              avatarUrl: "",
              role: "admin",
              permissions: { tasks: "write", admin: true },
              reauthAfter,
              membershipRevision: currentMemberRev,
              admissionRevision: 42,
            };
          },
        }),
      },
      GATEWAY: { idFromName: () => ({ toString: () => "gw-0" }) },
    } as unknown as AssemblyGatewayEnv;

    const ports = assemblyPorts(gwEnv);

    // 2a. loadSessionIdentity: 0 Control RPCs, 0 Tenant RPCs!
    const ident = await ports.control.loadSessionIdentity(minted!.token, "proj_ws");
    expect(ident.ok).toBe(true);
    if (ident.ok) expect(ident.value).toMatchObject({ authenticatedAt, account: { id: "acct_ws" } });
    expect(gwControlCalls).toBe(0);
    expect(gwTenantAdmits).toBe(0);

    // 2b. authenticateSession: 0 Control RPCs, 1 direct Tenant admit!
    const authed = await ports.control.authenticateSession(minted!.token, "proj_ws", tenantId);
    expect(authed.ok).toBe(true);
    if (authed.ok) {
      expect(authed.value.route.tenantId).toBe(tenantId);
      expect(authed.value.identity.authenticatedAt).toBe(authenticatedAt);
      expect(authed.value.member.id).toBe("mem_ws");
      expect(authed.value.admissionRevision).toBe(42);
    }
    expect(gwControlCalls).toBe(0);
    expect(gwTenantAdmits).toBe(1);

    // 2c. Cross-tenant / cross-project refused fail-closed with 0 Control RPCs!
    const wrongTenant = await ports.control.authenticateSession(minted!.token, "proj_ws", "other-tenant");
    expect(wrongTenant.ok).toBe(false);
    const wrongProject = await ports.control.authenticateSession(minted!.token, "other_proj", tenantId);
    expect(wrongProject.ok).toBe(false);
    expect(gwControlCalls).toBe(0);

    // 2d. Revalidation of wlt1. socket: 0 Control RPCs!
    const revalOk = await ports.control.revalidate([
      { connectionId: "c1", projectId: "proj_ws", token: minted!.token, impersonationId: "", accountId: "acct_ws", tenantId, memberId: "mem_ws" },
    ]);
    expect(revalOk).toEqual([true]);
    expect(gwControlCalls).toBe(0);

    // A cutoff after sign-in but before minting must also apply to revalidation.
    reauthAfter = authenticatedAt + 1;
    expect((await ports.control.authenticateSession(minted!.token, "proj_ws", tenantId)).ok).toBe(false);
    expect(await ports.control.revalidate([
      { connectionId: "c1", projectId: "proj_ws", token: minted!.token, impersonationId: "", accountId: "acct_ws", tenantId, memberId: "mem_ws" },
    ])).toEqual([false]);
    reauthAfter = authenticatedAt - 1;
    // 2e. Bumping membership_revision fences the stale wlt1. token fail-closed!
    currentMemberRev = 4;
    const staleAuth = await ports.control.authenticateSession(minted!.token, "proj_ws", tenantId);
    expect(staleAuth.ok).toBe(false);
    const revalStale = await ports.control.revalidate([
      { connectionId: "c1", projectId: "proj_ws", token: minted!.token, impersonationId: "", accountId: "acct_ws", tenantId, memberId: "mem_ws" },
    ]);
    expect(revalStale).toEqual([false]);
    expect(gwControlCalls).toBe(0);
  });

  it("mints wlt1. tokens via SessionControlObject POST /auth/edge-token only when signing keys are configured", async () => {
    const testEnv = env as unknown as TestEnv & {
      PUB_CONTROL: DurableObjectNamespace<import("../control").SessionControlObject>;
    };
    const { kid, privateKeyB64, publicKeyB64 } = await makeKeyEnv("k-ctrl-1");
    const ctrl = testEnv.PUB_CONTROL.getByName("control-edge-mint-test");

    // 1. Without GONVEX_EDGE_AUTH_PRIVATE_KEY/KID, POST /auth/edge-token fails closed with 404.
    const disabledResp = await ctrl.fetch(
      new Request("https://api.whagons.test/auth/edge-token", {
        method: "POST",
        headers: { authorization: "Bearer gvx_session_missing" },
      }),
    );
    expect(disabledResp.status).toBe(404);

    // 2. Verify mintEdgeTokenForSession returns null when signing keys are absent (0 behavior change).
    expect(await mintEdgeTokenForSession({}, sampleSession("t-none"))).toBeNull();

    // 3. Configure signing keys on the Control DO env and verify mintEdgeSessionToken -> stateless edge verify!
    const mintEnv: EdgeAuthEnv = {
      GONVEX_EDGE_AUTH_KID: kid,
      GONVEX_EDGE_AUTH_PRIVATE_KEY: privateKeyB64,
      GONVEX_EDGE_AUTH_PUBLIC_KEYS: `${kid}:${publicKeyB64}`,
    };
    const minted = await mintEdgeTokenForSession(mintEnv, sampleSession("t-ctrl-1", { projectId: "p-ctrl", accountId: "acc-ctrl", memberId: "mem-ctrl" }));
    expect(minted).not.toBeNull();
    expect(minted!.kid).toBe(kid);
    expect(minted!.token.startsWith("wlt1.")).toBe(true);
    // Secret key material never appears in the minted token or metadata.
    expect(minted!.token).not.toContain(privateKeyB64);

    // 4. Verify full WebSocket Session handshake: session.ready advertises edgeSessionToken: 1,
    //    client negotiates edgeSessionToken: 1 on auth with legacy gvx_session_, receives wlt1.
    //    in auth.result, and immediately serves R2 checkpoint with 0 DO hops!
    const { Session } = await import("../../session/session");
    const sentFrames: string[] = [];
    const sess = sampleSession("dod-tenant-ws-handshake", { projectId: "p-hs", accountId: "acc-hs", memberId: "mem-hs" });
    const ports = assemblyPorts({
      ...mintEnv,
      CONTROL: {
        getByName: () => ({
          sessionAuthenticate: async (_tok: string, _proj: string | undefined, _ten: string | undefined, opts?: { mintEdgeToken?: boolean }) => {
            const extra = opts?.mintEdgeToken ? await mintEdgeTokenForSession(mintEnv, sess) : null;
            return {
              ok: true,
              value: sess,
              expiresAt: Date.now() + 900_000,
              ...(extra ? { edgeToken: extra.token, edgeTokenExpiresAt: extra.expiresAtMs } : {}),
            };
          },
          moduleInfo: async () => ({ artifactHash: "hash-hs", clientContract: null }),
          moduleEpoch: async () => "epoch-hs",
          connectionState: async () => {},
        }),
      },
      TENANT: { getByName: () => ({}) },
      GATEWAY: { idFromName: () => ({ toString: () => "gw-hs" }) },
    } as unknown as AssemblyGatewayEnv);

    const wsSession = Session.open({
      connectionId: "conn-hs-1",
      publicTransport: false,
      ports,
      ready: { runtimeVersion: "dev", presence: true, edgeSessionToken: true },
      sink: { send: (text) => { sentFrames.push(text); }, close: () => {} },
      host: "gw-hs",
    });
    const readyFrame = JSON.parse(sentFrames[0]!) as { type: string; capabilities: Record<string, unknown> };
    expect(readyFrame.type).toBe("session.ready");
    expect(readyFrame.capabilities.edgeSessionToken).toBe(1);

    await wsSession.receive(JSON.stringify({
      type: "auth",
      id: "auth-1",
      token: "gvx_session_legacy_token",
      project: "p-hs",
      tenant: "dod-tenant-ws-handshake",
      capabilities: { edgeSessionToken: 1 },
    }));
    const authFrame = JSON.parse(sentFrames[1]!) as { type: string; result: Record<string, unknown> };
    expect(authFrame.type).toBe("auth.result");
    expect(typeof authFrame.result.edgeToken).toBe("string");
    expect((authFrame.result.edgeToken as string).startsWith("wlt1.")).toBe(true);
    expect(typeof authFrame.result.edgeTokenExpiresAt).toBe("number");
  });

  it("integrates wlt1. edge auth, router prewarm, and checkpoint admin routes with multi-region tenantStub placement", async () => {
    const { edgeEnv } = await makeKeyEnv("k-multi-1");
    const tenantId = "dod-eu-tenant";
    const minted = await mintEdgeTokenForSession(
      edgeEnv,
      sampleSession(tenantId, { projectId: "proj_multi", accountId: "acct_eu", memberId: "mem_eu", membershipRev: 2 }),
    );
    expect(minted).not.toBeNull();

    // 1. Multi-region /ws upgrade: stateless wlt1. verify skips unscoped env.TENANT prewarm and makes 0 Control calls.
    let unscopedPings = 0;
    let routerControlCalls = 0;
    const multiRouterEnv = {
      ...edgeEnv,
      GONVEX_ALLOWED_REGIONS: "default,eu",
      GATEWAY: {
        getByName: () => ({ fetch: async () => new Response("ok", { status: 200 }) }),
      },
      CONTROL: {
        getByName: () => { routerControlCalls++; throw new Error("Control must NOT be called"); },
      },
      TENANT: {
        getByName: () => ({ ping: async () => { unscopedPings++; return Date.now(); } }),
        jurisdiction: () => ({
          getByName: () => ({ ping: async () => { unscopedPings++; return Date.now(); } }),
        }),
      },
    } as unknown as WebSocketRouteEnv;
    const wsRes = await handleWebSocketUpgrade(
      new Request(`https://api.whagons.test/ws?edgeToken=${encodeURIComponent(minted!.token)}`, {
        headers: { upgrade: "websocket" },
      }),
      multiRouterEnv,
      { waitUntil: () => {} },
    );
    expect(wsRes.status).toBe(200);
    expect(routerControlCalls).toBe(0);
    expect(unscopedPings).toBe(0);

    // 2. Multi-region Gateway assemblyPorts: wlt1. resolves EU placement once (cached) and routes admit + revalidate to EU + weur.
    const routedCalls: Array<{ jurisdiction: string | null; name: string; locationHint: string | undefined }> = [];
    let placementLookups = 0;
    const makeNs = (jurisdiction: string | null) => ({
      getByName: (name: string, options?: { locationHint?: string }) => {
        routedCalls.push({ jurisdiction, name, locationHint: options?.locationHint });
        return {
          admit: async () => ({
            id: "mem_eu",
            accountId: "acct_eu",
            status: "active",
            displayName: "EU User",
            avatarUrl: "",
            role: "admin",
            permissions: { tasks: "write" },
            membershipRevision: 2,
            admissionRevision: 9,
          }),
          operatorCheckpointStatus: async () => ({
            enabled: true,
            bucketBound: true,
            state: { epoch: 1, lastSeq: 3, lastManifestKey: null, totalRows: 10 },
          }),
        };
      },
      jurisdiction: (j: string) => makeNs(j),
    });

    const multiGwEnv = {
      ...edgeEnv,
      GONVEX_ALLOWED_REGIONS: "default,eu",
      CONTROL: {
        getByName: () => ({
          tenantPlacement: async (_project: string, tId: string) => {
            placementLookups++;
            return tId === tenantId ? { region: "eu", locationHint: "weur" } : null;
          },
          operatorBackupTenants: async () => [{ projectId: "proj_multi", tenantId, region: "eu", locationHint: "weur" }],
        }),
      },
      TENANT: makeNs(null),
      GATEWAY: { idFromName: () => ({ toString: () => "gw-multi" }) },
    } as unknown as AssemblyGatewayEnv;

    const ports = assemblyPorts(multiGwEnv);
    const authed = await ports.control.authenticateSession(minted!.token, "proj_multi", tenantId);
    expect(authed.ok).toBe(true);
    if (authed.ok) {
      expect(authed.value.route.region).toBe("eu");
      expect(authed.value.route.locationHint).toBe("weur");
    }
    const reval = await ports.control.revalidate([
      { connectionId: "c-eu", projectId: "proj_multi", token: minted!.token, impersonationId: "", accountId: "acct_eu", tenantId, memberId: "mem_eu" },
    ]);
    expect(reval).toEqual([true]);
    expect(placementLookups).toBe(1); // cached across authenticateSession + revalidate
    expect(routedCalls).toEqual([
      { jurisdiction: "eu", name: tenantId, locationHint: "weur" },
      { jurisdiction: "eu", name: tenantId, locationHint: "weur" },
    ]);

    // 3. Multi-region Checkpoint admin route resolves EU placement from Control and fails closed on bad placement.
    const multiAdminEnv = {
      ...multiGwEnv,
      GONVEX_ADMIN_KEY: ADMIN_KEY,
    } as unknown as CheckpointsEnv;
    const statusOk = await handleCheckpointAdminRequest(
      new Request(`https://api.whagons.test/_gonvex/checkpoints/status?tenant=${tenantId}`, {
        headers: { authorization: `Bearer ${ADMIN_KEY}` },
      }),
      multiAdminEnv,
    );
    expect(statusOk?.status).toBe(200);
    expect(routedCalls[2]).toEqual({ jurisdiction: "eu", name: tenantId, locationHint: "weur" });

    const badPlacement = await handleCheckpointAdminRequest(
      new Request(`https://api.whagons.test/_gonvex/checkpoints/status?tenant=${tenantId}&region=eu&locationHint=sam`, {
        headers: { authorization: `Bearer ${ADMIN_KEY}` },
      }),
      multiAdminEnv,
    );
    expect(badPlacement?.status).toBe(400);
  });
});
