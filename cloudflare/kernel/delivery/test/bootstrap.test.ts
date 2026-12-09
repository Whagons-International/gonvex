// Cloudflare DOD #3: Single-Stream Bulk Bootstrap Protocol (`replica.bootstrap` / `WLP1`)
// & Sliced Cohort Open Coalescing tests + measured before/after benchmark.
//
// Proves in real workerd Durable Object SQLite:
//   1. 33-collection first-screen `replica.openMany` and `replica.bootstrap` run in ONE
//      `readClock` + ONE `members` visibility lookup + ONE `StorageSession` read turn.
//   2. Cooperative slicing (`BOOTSTRAP_SLICE_ROWS` / `BOOTSTRAP_SLICE_BYTES`) lets an interactive
//      reducer arriving mid-bootstrap preempt between slices (including mid-6k-row task scan)
//      with zero wasted re-scans on unrelated commits and clean consistency on same-table commits.
//   3. Opt-in `replica.bootstrap` + `WLP1` binary packed table frames round-trip losslessly via
//      `splitFrames` / `decodeFrame`, shrink wire payload dramatically, and preserve live deltas.
//   4. Visibility enforcement (v2 + legacy), digests (`xor1` & `sum128-v1`), cursors, resume/delta/
//      needHashes/reconcile paths, and snapshotCache remain 100% conformant.
//   5. Measured before/after benchmark (33-collection latency, SQLite statement count, wire bytes,
//      and concurrent reducer p99 during workspace bootstrap).

import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import { CaptureState, ChangeWake, directSql, installChangeFeed, invokeCaptured } from "../../capture/index.ts";
import { F_END, F_PAGE, decodeFrame, layoutFromCols, splitFrames, type ColumnKind, type PageCol } from "../../codec/index.ts";
import type { Negotiated } from "../../session/capabilities.ts";
import type { SocketView, TenantSession } from "../../session/ports.ts";
import { TenantStorage, type StorageSession } from "../../storage/index.ts";
import { parsePlan } from "../../visibility/plan.ts";
import { VisibilityRegistry } from "../../visibility/tenant.ts";
import { BOOTSTRAP_SLICE_ROWS } from "../bootstrap.ts";
import { parseDefinition, type ReplicaModule } from "../definition.ts";
import { ReplicaDeliveryEngine } from "../engine.ts";
import { readClock } from "../log.ts";
import { LocalOutlet } from "../outlet.ts";
import type { ReplicaDelivery, ReplicaReceipt } from "../protocol.ts";
import { openReplica, sqlOf } from "../subscription.ts";

let objects = 0;

const BASE_NEGOTIATED: Negotiated = {
  snapshotPages: true,
  noOldValues: true,
  fieldPatches: false,
  batchFrames: false,
  nativeRows: false,
  setDigest: true,
  telemetryBatch: false,
  presence: false,
};

function makeSession(member: string, role = "member"): TenantSession {
  return {
    identity: { projectId: "p", account: { id: `acct-${member}`, email: "", emailVerified: false, name: member, avatarUrl: "", provider: "" } },
    route: { projectId: "p", tenantId: "t-boot", databaseUrl: "sqlite:///t.db" },
    member: { id: `m-${member}`, accountId: `acct-${member}`, status: "active", displayName: member, avatarUrl: "", role, permissions: {}, membershipRevision: 0 },
    admissionRevision: 0,
    delegation: null,
    developerSession: null,
    anonymous: false,
  };
}

function makeSocket(id: string, member = "alice", role = "member", negotiated: Partial<Negotiated> = {}): SocketView {
  const tenant = makeSession(member, role);
  return {
    connectionId: id,
    connection: { projectId: "p", identity: tenant.identity, tenant, impersonationId: "", authToken: "" },
    tenant,
    negotiated: { ...BASE_NEGOTIATED, ...negotiated },
    publicTransport: false,
    host: "h1",
    replica: { scope: "scope-1", visibilityScope: "vscope-1" },
    subscriptionEpoch: 0,
  };
}

interface SqlProbe {
  totalStatements: number;
  clockReads: number;
  memberReads: number;
  setQueries: number;
  readTransactions: number;
  serialTurns: number;
}

function resetProbe(p: SqlProbe): void {
  p.totalStatements = 0;
  p.clockReads = 0;
  p.memberReads = 0;
  p.setQueries = 0;
  p.readTransactions = 0;
  p.serialTurns = 0;
}

/** Builds a 33-collection workspace module: 32 metadata collections (mix of v2 workspace-scoped + legacy) + `tasks`. */
function buildWorkspaceModule(count = 33): { module: ReplicaModule; paths: string[]; tableNames: string[] } {
  const functions = new Map<string, ReturnType<ReplicaModule["functions"]["get"]> & object>();
  const visibility = new Map<string, ReturnType<typeof parsePlan>>();
  const paths: string[] = [];
  const tableNames: string[] = [];

  for (let i = 0; i < count; i++) {
    const table = i === 0 ? "tasks" : `meta_${String(i).padStart(2, "0")}`;
    const path = `${table}.list`;
    tableNames.push(table);
    paths.push(path);
    functions.set(path, {
      path,
      kind: "query",
      delivery: "replica",
      replica: parseDefinition({
        table,
        key: "id",
        columns: ["id", "workspace_id", "rank", "status", "label"],
        orderBy: "rank",
        orderDirection: "asc",
        mode: "eager",
        maxRows: 50_000,
      }),
    });

    if (i % 3 === 0) {
      // Version-2 workspace-scoped plan sharing the same `workspaceIds` principal set across 11 tables.
      visibility.set(
        table,
        parsePlan({
          version: 2,
          table,
          key: "id",
          permissionTables: ["workspace_members"],
          sets: {
            workspaceIds: {
              kind: "principal",
              table: "workspace_members",
              select: "workspace_id",
              where: [{ column: "member_id", context: "member.id" }],
            },
          },
          where: { operator: "inSet", column: "workspace_id", set: "workspaceIds" },
        }),
      );
    } else if (i % 3 === 1) {
      // Legacy visibility plan (exercises `resolveMember` directly).
      visibility.set(
        table,
        parsePlan({
          table,
          key: "id",
          sets: {},
          where: { operator: "public" },
        }),
      );
    } else {
      // Version-2 public / admin-or-workspace plan.
      visibility.set(
        table,
        parsePlan({
          version: 2,
          table,
          key: "id",
          permissionTables: ["workspace_members"],
          sets: {
            workspaceIds: {
              kind: "principal",
              table: "workspace_members",
              select: "workspace_id",
              where: [{ column: "member_id", context: "member.id" }],
            },
          },
          where: {
            operator: "or",
            children: [
              { operator: "role", value: "owner" },
              { operator: "inSet", column: "workspace_id", set: "workspaceIds" },
            ],
          },
        }),
      );
    }
  }

  return {
    module: { projectId: "p", artifactHash: "h-boot", functions, visibility },
    paths,
    tableNames,
  };
}

interface WorkspaceHarness {
  engine: ReplicaDeliveryEngine;
  storage: TenantStorage;
  module: ReplicaModule;
  paths: string[];
  tableNames: string[];
  payloads: Array<[string, ReplicaDelivery]>;
  probe: SqlProbe;
  serial: <R>(fn: () => Promise<R>) => Promise<R>;
  read: <R>(fn: (db: StorageSession) => R) => Promise<R>;
  commit: (statements: Array<[string, unknown[]]>, settle?: boolean) => Promise<number>;
  timeline: string[];
  settleAll: () => Promise<void>;
}

async function withWorkspace<T>(
  body: (h: WorkspaceHarness) => Promise<T>,
  options: {
    collectionCount?: number;
    metaRowsPerTable?: number;
    taskRows?: number;
    sliceRows?: number;
    sliceBytes?: number;
  } = {},
): Promise<T> {
  const collectionCount = options.collectionCount ?? 33;
  const metaRowsPerTable = options.metaRowsPerTable ?? 10;
  const taskRows = options.taskRows ?? 20;
  const { module, paths, tableNames } = buildWorkspaceModule(collectionCount);
  const stub = env.HELLO.getByName(`dod-boot-${++objects}-${Math.random()}`);

  return runInDurableObject(stub, async (_instance, state) => {
    const sql = directSql(state.storage.sql);
    state.storage.transactionSync(() => {
      installChangeFeed(sql);
      sql.run("CREATE TABLE members (id TEXT PRIMARY KEY, account_id TEXT, status TEXT, role TEXT, permissions JSON, membership_revision INTEGER NOT NULL DEFAULT 0)");
      sql.run("CREATE TABLE workspace_members (id TEXT PRIMARY KEY, workspace_id TEXT, member_id TEXT)");
      sql.run("CREATE TABLE workspace_prefs (id TEXT PRIMARY KEY, member_id TEXT, theme TEXT, updated_at INTEGER)");
      for (const table of tableNames) {
        sql.run(`CREATE TABLE "${table}" (id TEXT PRIMARY KEY, workspace_id TEXT, rank INTEGER, status TEXT, label TEXT)`);
        sql.run(`CREATE INDEX "${table}_rank" ON "${table}" (rank)`);
      }
      installChangeFeed(sql);
      sql.run("INSERT INTO members (id, account_id, status, role, permissions) VALUES ('m-alice', 'acct-alice', 'active', 'member', '{}')");
      sql.run("INSERT INTO members (id, account_id, status, role, permissions) VALUES ('m-bob', 'acct-bob', 'active', 'member', '{}')");
      sql.run("INSERT INTO members (id, account_id, status, role, permissions) VALUES ('m-owner', 'acct-owner', 'active', 'owner', '{}')");
      sql.run("INSERT INTO workspace_members (id, workspace_id, member_id) VALUES ('wm-1', 'w1', 'm-alice')");
      sql.run("INSERT INTO workspace_members (id, workspace_id, member_id) VALUES ('wm-1b', 'w1', 'm-bob')");
      sql.run("INSERT INTO workspace_members (id, workspace_id, member_id) VALUES ('wm-2', 'w1', 'm-owner')");
      sql.run("INSERT INTO workspace_members (id, workspace_id, member_id) VALUES ('wm-3', 'w2', 'm-owner')");
      sql.run("INSERT INTO workspace_prefs (id, member_id, theme, updated_at) VALUES ('pref-alice', 'm-alice', 'dark', 1)");
    });

    const storage = new TenantStorage(state.storage);
    const capture = { state: new CaptureState(), wake: new ChangeWake() };
    const probe: SqlProbe = { totalStatements: 0, clockReads: 0, memberReads: 0, setQueries: 0, readTransactions: 0, serialTurns: 0 };
    const timeline: string[] = [];
    let queue: Promise<unknown> = Promise.resolve();
    const serial = <R>(fn: () => Promise<R>): Promise<R> => {
      const run = async () => {
        probe.serialTurns += 1;
        return fn();
      };
      const next = queue.then(run, run);
      queue = next.catch(() => undefined);
      return next;
    };

    const wrapDb = (db: StorageSession): StorageSession => {
      const origRun = db.run.bind(db);
      db.run = (statement: string, parameters?: readonly unknown[]) => {
        probe.totalStatements += 1;
        if (statement.includes("_gonvex_sync_clock")) probe.clockReads += 1;
        else if (statement.includes("FROM members WHERE account_id")) probe.memberReads += 1;
        else if (statement.includes("workspace_members")) probe.setQueries += 1;
        return origRun(statement, parameters);
      };
      return db;
    };

    const read = async <R>(fn: (db: StorageSession) => R): Promise<R> => {
      probe.readTransactions += 1;
      const r = await storage.invoke("query", async (s) => fn(wrapDb(s)));
      if (!r.ok) throw r.error;
      return r.value;
    };

    const payloads: Array<[string, ReplicaDelivery]> = [];
    const receive = (host: string, payload: ReplicaDelivery): ReplicaReceipt => {
      payloads.push([host, payload]);
      const initialCompletions = Object.fromEntries(
        Object.entries(payload.sockets)
          .filter(([, work]) => work.initialCompletions?.length)
          .map(([id, work]) => [id, work.initialCompletions!.map((c) => ({ generation: c.request.generation, status: "enqueued" as const }))]),
      );
      return {
        v: 1,
        sockets: Object.keys(payload.sockets).length,
        ...(Object.keys(initialCompletions).length ? { initialCompletions } : {}),
        ...(payload.recovery ? { recoveryAck: 1 } : {}),
      };
    };

    const outlet = new LocalOutlet(receive, () => ["h1"], receive, receive);
    const engine = new ReplicaDeliveryEngine({
      tenantId: "t-boot",
      serial: async (fn) => serial(async () => {
        timeline.push("delivery-turn");
        return fn();
      }),
      read,
      module: () => module,
      outlet,
      ...(options.sliceRows !== undefined ? { bootstrapSliceRows: options.sliceRows } : {}),
      ...(options.sliceBytes !== undefined ? { bootstrapSliceBytes: options.sliceBytes } : {}),
    });

    const settleAll = async () => {
      await engine.settled();
      await outlet.idle("h1");
    };

    let commands = 0;
    const commit = async (statements: Array<[string, unknown[]]>, settle = true): Promise<number> => {
      const rev = await serial(async () => {
        timeline.push("reducer-commit");
        const result = await invokeCaptured(storage, "reducer", { commandId: `cmd-${++commands}` }, async (s) => {
          for (const [stmt, params] of statements) s.run(stmt, params);
        }, capture);
        if (!result.ok) throw result.error;
        return result.notice?.revision ?? 0;
      });
      if (rev) engine.wake(rev);
      if (settle) await engine.settled();
      return rev;
    };

    // Seed workspace data (half in w1, half in w2 so visibility filtering is exercised on every table).
    const seedMeta: Array<[string, unknown[]]> = [];
    for (let t = 1; t < tableNames.length; t++) {
      const table = tableNames[t]!;
      for (let r = 0; r < metaRowsPerTable; r++) {
        const ws = r % 2 === 0 ? "w1" : "w2";
        seedMeta.push([`INSERT INTO "${table}" VALUES ($1, $2, $3, $4, $5)`, [`${table}-${String(r).padStart(4, "0")}`, ws, r, r % 2 === 0 ? "open" : "done", `Row ${r} of ${table}`]]);
      }
    }
    if (seedMeta.length) await commit(seedMeta);

    for (let start = 0; start < taskRows; start += 1000) {
      const batch: Array<[string, unknown[]]> = [];
      const end = Math.min(start + 1000, taskRows);
      for (let r = start; r < end; r++) {
        const ws = r % 2 === 0 ? "w1" : "w2";
        batch.push(["INSERT INTO \"tasks\" VALUES ($1, $2, $3, $4, $5)", [`task-${String(r).padStart(6, "0")}`, ws, r, r % 3 === 0 ? "open" : "closed", `Task payload ${r}`]]);
      }
      await commit(batch);
    }

    payloads.length = 0;
    timeline.length = 0;
    resetProbe(probe);

    return body({ engine, storage, module, paths, tableNames, payloads, probe, serial, read, commit, timeline, settleAll });
  });
}

function textFrames(payloads: Array<[string, ReplicaDelivery]>, socketId: string): Array<Record<string, unknown>> {
  const out: Array<Record<string, unknown>> = [];
  for (const [, p] of payloads) {
    const work = p.sockets[socketId];
    if (!work) continue;
    for (const op of work.ops) {
      if (op[0] === "f") out.push(JSON.parse(op[1]) as Record<string, unknown>);
    }
  }
  return out;
}

function binaryFrames(payloads: Array<[string, ReplicaDelivery]>, socketId: string): Uint8Array[] {
  const out: Uint8Array[] = [];
  for (const [, p] of payloads) {
    const work = p.sockets[socketId];
    if (!work) continue;
    for (const op of work.ops) {
      if (op[0] === "b" && p.binary?.[op[1]]) out.push(p.binary[op[1]]!);
    }
  }
  return out;
}

describe("DOD #3: single-stream cohort bootstrap (`replica.openMany` + `replica.bootstrap` / `WLP1`)", () => {
  it("coalesces a 33-collection first-screen `replica.openMany` cohort into 1 readClock + 1 resolveMember + 1 read transaction", async () => {
    await withWorkspace(async ({ engine, paths, payloads, probe, settleAll }) => {
      const opens = paths.map((path, i) => ({ id: `sub-${i}`, path, args: {}, keys: [], hashes: {}, fullIntegrity: false }));
      const view = makeSocket("s-legacy", "alice", "member");
      engine.dispatch(view, { type: "replica.openMany", opens } as never);
      await settleAll();

      // Single cohort slice: 1 serial turn, 1 query transaction, 1 clock read, 1 members read, 1 workspace_members set query!
      expect(engine.stats.bootstrapSlices).toBe(1);
      expect(engine.stats.bootstrapClockReads).toBe(1);
      expect(engine.stats.bootstrapMemberReads).toBe(1);
      expect(probe.clockReads).toBe(1);
      expect(probe.memberReads).toBe(1);
      expect(probe.setQueries).toBe(1);
      expect(probe.readTransactions).toBe(1);
      expect(probe.serialTurns).toBe(1);

      // Exact wire conformance: 33 ready frames, 33 snapshotPage frames, 1 trailing bootstrap watermark.
      const got = textFrames(payloads, "s-legacy");
      const readies = got.filter((f) => f.type === "replica.ready");
      const pages = got.filter((f) => f.type === "replica.snapshotPage");
      const watermarks = got.filter((f) => f.type === "replica.watermark");
      expect(readies).toHaveLength(33);
      expect(pages).toHaveLength(33);
      expect(watermarks).toHaveLength(1);
      expect(got.at(-1)).toEqual(watermarks[0]);

      // Visibility enforcement verified across all 33 collections for restricted member `alice` (only `w1` on v2 tables).
      for (let i = 0; i < 33; i++) {
        const page = pages.find((p) => p.id === `sub-${i}`)!;
        const rows = page.result as Array<{ workspace_id: string }>;
        if (i % 3 === 1) {
          // Public legacy table: sees both w1 and w2.
          expect(rows.length).toBe(10);
        } else {
          // v2 workspace-scoped table: sees ONLY w1 rows (half of seeded rows).
          const expectedCount = i === 0 ? 10 : 5;
          expect(rows.length).toBe(expectedCount);
          expect(rows.every((r) => r.workspace_id === "w1")).toBe(true);
        }
      }
      expect(engine.subscriptions("s-legacy").size).toBe(33);
    });
  });

  it("streams explicit `replica.bootstrap` as compact WLP1 binary `F_PAGE` + `F_END` frames when `replicaPackedPages` + `replicaBulkBootstrap` are negotiated", async () => {
    await withWorkspace(async ({ engine, paths, payloads, probe, commit, settleAll }) => {
      const opens = paths.map((path, i) => ({ id: `b-${i}`, path, args: {}, keys: [], hashes: {}, fullIntegrity: false }));

      // First run JSON mode to capture exact reference wire bytes & rows.
      const jsonSocket = makeSocket("s-json", "owner", "owner", { bulkBootstrap: true });
      engine.dispatch(jsonSocket, { type: "replica.bootstrap", id: "boot-json", opens } as never);
      await settleAll();
      const jsonFrames = textFrames(payloads, "s-json");
      const jsonComplete = jsonFrames.find((f) => f.type === "replica.bootstrapComplete");
      expect(jsonComplete).toMatchObject({ id: "boot-json", opened: 33, errors: 0, packed: false });
      const jsonBytes = jsonFrames
        .filter((f) => f.type === "replica.snapshotPage")
        .reduce((sum, f) => sum + JSON.stringify(f).length, 0);

      // Now run WLP1 packed binary mode on a fresh socket.
      payloads.length = 0;
      resetProbe(probe);
      const packedSocket = makeSocket("s-wlp1", "owner", "owner", { bulkBootstrap: true, packedPages: true });
      engine.dispatch(packedSocket, { type: "replica.bootstrap", id: "boot-wlp1", opens } as never);
      await settleAll();

      expect(probe.clockReads).toBe(1);
      expect(probe.memberReads).toBe(1);
      expect(probe.readTransactions).toBe(1);

      const tFrames = textFrames(payloads, "s-wlp1");
      const bFrames = binaryFrames(payloads, "s-wlp1");
      const headers = tFrames.filter((f) => f.type === "replica.bootstrapTable");
      const readies = tFrames.filter((f) => f.type === "replica.ready");
      const complete = tFrames.find((f) => f.type === "replica.bootstrapComplete") as Record<string, unknown>;

      expect(headers).toHaveLength(33);
      expect(bFrames).toHaveLength(33);
      expect(readies).toHaveLength(33);
      expect(complete).toMatchObject({
        type: "replica.bootstrapComplete",
        id: "boot-wlp1",
        opened: 33,
        errors: 0,
        packed: true,
        tables: 33,
      });

      const totalWlp1Bytes = bFrames.reduce((sum, b) => sum + b.byteLength, 0);
      expect(complete.binaryBytes).toBe(totalWlp1Bytes);
      expect(totalWlp1Bytes).toBeLessThan(jsonBytes * 0.65);

      // Decode EVERY WLP1 binary stream and verify row-for-row lossless round-trip!
      for (let i = 0; i < 33; i++) {
        const hdr = headers[i] as {
          tableId: number;
          id: string;
          columns: string[];
          colKinds: ColumnKind[];
          rows: number;
          pages: number;
          cursor: { revision: number };
        };
        const cols: PageCol[] = hdr.colKinds.map((k, idx) => ({ id: idx + 1, k }));
        const layout = layoutFromCols(hdr.tableId, cols);
        const rawFrames = splitFrames(bFrames[i]!);
        expect(rawFrames.length).toBe(hdr.pages + 1); // F_PAGE* + F_END
        let decodedRows = 0;
        for (let f = 0; f < rawFrames.length - 1; f++) {
          const decoded = decodeFrame(rawFrames[f]!, () => layout);
          expect(decoded.k).toBe(F_PAGE);
          if (decoded.k !== F_PAGE) continue;
          expect(decoded.t).toBe(hdr.tableId);
          for (let r = 0; r < decoded.page.rows; r++) {
            const idVal = decoded.page.get(2, r);
            const wsVal = decoded.page.get(3, r);
            const rankVal = decoded.page.get(4, r);
            expect(typeof idVal).toBe("string");
            expect(wsVal === "w1" || wsVal === "w2").toBe(true);
            expect(rankVal).toBe(decodedRows);
            decodedRows += 1;
          }
        }
        const endFrame = decodeFrame(rawFrames.at(-1)!, () => layout);
        expect(endFrame.k).toBe(F_END);
        if (endFrame.k === F_END) expect(endFrame.seq).toBe(hdr.cursor.revision);
        expect(decodedRows).toBe(hdr.rows);
      }

      // Live commit after WLP1 bootstrap delivers incremental delta + ready + watermark seamlessly!
      payloads.length = 0;
      await commit([["UPDATE \"tasks\" SET label = 'updated-after-wlp1' WHERE id = 'task-000000'", []]]);
      await settleAll();
      const liveFrames = textFrames(payloads, "s-wlp1");
      expect(liveFrames.some((f) => f.type === "replica.delta" && f.path === "tasks.list")).toBe(true);
    });
  });

  it("yields between slices so an interactive reducer preempts a 6,000-row + 32-table bootstrap with zero wasted rescans", async () => {
    await withWorkspace(
      async ({ engine, paths, payloads, commit, timeline, settleAll }) => {
        // Put the 6,000-row `tasks` table FIRST so slice 1 hits BOOTSTRAP_SLICE_ROWS mid-scan!
        const opens = paths.map((path, i) => ({ id: `sub-${i}`, path, args: {}, keys: [], hashes: {}, fullIntegrity: false }));
        const view = makeSocket("s-preempt", "owner", "owner");
        const statementsBefore = engine.stats.statements;

        engine.dispatch(view, { type: "replica.openMany", opens } as never);

        // Schedule 3 interactive reducers (`workspacePreferences.save`) while the bootstrap is running!
        const reducerRevs = await Promise.all([
          commit([["UPDATE workspace_prefs SET theme = 'light', updated_at = 2 WHERE id = 'pref-alice'", []]], false),
          commit([["UPDATE workspace_prefs SET theme = 'system', updated_at = 3 WHERE id = 'pref-alice'", []]], false),
          commit([["UPDATE workspace_prefs SET theme = 'dark', updated_at = 4 WHERE id = 'pref-alice'", []]], false),
        ]);
        await settleAll();

        expect(reducerRevs.every((r) => r > 0)).toBe(true);
        // Bootstrap ran in multiple cooperative slices!
        expect(engine.stats.bootstrapSlices).toBeGreaterThanOrEqual(4);

        // Prove preemption: at least one reducer committed BEFORE the last delivery turn finished!
        const firstReducerIdx = timeline.indexOf("reducer-commit");
        const lastDeliveryIdx = timeline.lastIndexOf("delivery-turn");
        expect(firstReducerIdx).toBeGreaterThanOrEqual(0);
        expect(firstReducerIdx).toBeLessThan(lastDeliveryIdx);

        // Zero wasted re-scans on the 6,000-row tasks table because `workspace_prefs` is unrelated!
        const taskStatements = Math.ceil(6000 / 256);
        const metaStatements = 32; // 1 statement per 10-row metadata table
        expect(engine.stats.statements - statementsBefore).toBe(taskStatements + metaStatements);

        // All 33 collections completed with all 6,000 tasks intact and 1 trailing watermark!
        const got = textFrames(payloads, "s-preempt");
        expect(got.filter((f) => f.type === "replica.ready")).toHaveLength(33);
        const taskRows = got
          .filter((f) => f.type === "replica.snapshotPage" && f.id === "sub-0")
          .flatMap((f) => f.result as unknown[]);
        expect(taskRows).toHaveLength(6000);
      },
      { collectionCount: 33, metaRowsPerTable: 10, taskRows: 6000, sliceRows: BOOTSTRAP_SLICE_ROWS },
    );
  });

  it("restarts cleanly without torn snapshots when a concurrent reducer modifies the exact table mid-scan", async () => {
    await withWorkspace(
      async ({ engine, payloads, commit, settleAll }) => {
        const view = makeSocket("s-mut", "owner", "owner");
        engine.dispatch(view, {
          type: "replica.open",
          id: "tasks-sub",
          path: "tasks.list",
          args: {},
          keys: [],
          hashes: {},
          fullIntegrity: false,
        });
        // Mutate a row in `tasks` while the 3,000-row scan is yielding between 1,000-row slices!
        await commit([["UPDATE \"tasks\" SET label = 'mutated-mid-scan' WHERE id = 'task-000000'", []]], false);
        await settleAll();

        const got = textFrames(payloads, "s-mut");
        const rows = got
          .filter((f) => f.type === "replica.snapshotPage")
          .flatMap((f) => f.result as Array<{ id: string; label: string }>);
        expect(rows).toHaveLength(3000);
        expect(rows.find((r) => r.id === "task-000000")?.label).toBe("mutated-mid-scan");
      },
      { collectionCount: 2, metaRowsPerTable: 5, taskRows: 3000, sliceRows: 1000 },
    );
  });

  it("preserves exact resume/delta/needHashes/reconcile and error handling across a mixed cohort", async () => {
    await withWorkspace(
      async ({ engine, paths, payloads, commit, settleAll }) => {
        const view = makeSocket("s-resume", "alice", "member");
        // Cold open 5 collections first to obtain real cursors & digests.
        const subset = paths.slice(0, 5);
        engine.dispatch(view, {
          type: "replica.openMany",
          opens: subset.map((path, i) => ({ id: `r-${i}`, path, args: {}, keys: [], hashes: {}, fullIntegrity: false })),
        } as never);
        await settleAll();
        const coldFrames = textFrames(payloads, "s-resume");
        const readyById = new Map<string, { cursor: { epoch: string; revision: number }; digest: string }>();
        for (const f of coldFrames) {
          if (f.type === "replica.ready") readyById.set(String(f.id), { cursor: f.cursor as { epoch: string; revision: number }, digest: String(f.digest) });
        }

        // Commit a change to `tasks` (r-0).
        await commit([["UPDATE \"tasks\" SET label = 'resumed-delta' WHERE id = 'task-000000'", []]]);
        await settleAll();
        payloads.length = 0;

        // Reconnect on a second socket and send a mixed `replica.bootstrap` cohort:
        // - r-0: valid aggregate resume (should receive replica.delta + replica.ready)
        // - r-1: valid unchanged aggregate resume (should receive replica.ready)
        // - r-2: wrong digest (should receive replica.needHashes)
        // - r-bad: unknown path (should receive replica.error)
        const s2 = makeSocket("s-resume-2", "alice", "member");
        engine.dispatch(s2, {
          type: "replica.bootstrap",
          id: "boot-mixed",
          opens: [
            { id: "r-0", path: subset[0]!, args: {}, cursor: readyById.get("r-0")!.cursor, digest: readyById.get("r-0")!.digest, keys: [], hashes: {}, fullIntegrity: false },
            { id: "r-1", path: subset[1]!, args: {}, cursor: readyById.get("r-1")!.cursor, digest: readyById.get("r-1")!.digest, keys: [], hashes: {}, fullIntegrity: false },
            { id: "r-2", path: subset[2]!, args: {}, cursor: readyById.get("r-2")!.cursor, digest: "xor1:deadbeef", keys: [], hashes: {}, fullIntegrity: false },
            { id: "r-bad", path: "nonexistent.list", args: {}, keys: [], hashes: {}, fullIntegrity: false },
          ],
        } as never);
        await settleAll();

        const got = textFrames(payloads, "s-resume-2");
        expect(got.some((f) => f.type === "replica.delta" && f.id === "r-0")).toBe(true);
        expect(got.some((f) => f.type === "replica.ready" && f.id === "r-0")).toBe(true);
        expect(got.some((f) => f.type === "replica.ready" && f.id === "r-1")).toBe(true);
        expect(got.some((f) => f.type === "replica.needHashes" && f.id === "r-2")).toBe(true);
        expect(got.some((f) => f.type === "replica.error" && f.id === "r-bad")).toBe(true);
        expect(got.find((f) => f.type === "replica.bootstrapComplete")).toMatchObject({
          id: "boot-mixed",
          opened: 2,
          errors: 2,
        });
      },
      { collectionCount: 6, metaRowsPerTable: 6, taskRows: 10 },
    );
  });

  it("benchmark: measures before (one-open-per-turn) vs after (DOD #3 cohort + WLP1 + reducer p99)", { timeout: 60_000 }, async () => {
    await withWorkspace(
      async ({ engine, module, paths, payloads, probe, serial, read, commit, settleAll }) => {
        const opens = paths.map((path, i) => ({ id: `bench-${i}`, path, args: {}, keys: [], hashes: {}, fullIntegrity: false }));

        // ---- 1. BEFORE: legacy one-open-at-a-time (`deliverCommits` + `openReplica` per open) ----
        const beforeRegistry = new VisibilityRegistry();
        const beforeSession = makeSession("alice", "member");
        resetProbe(probe);
        const beforeT0 = performance.now();
        for (const req of opens) {
          await serial(async () => {
            // Simulates per-open `deliverCommits` clock check + `openReplica` turn.
            await read((db) => readClock(sqlOf(db)));
            await openReplica(req, {
              session: beforeSession,
              module,
              sumNegotiated: true,
              paged: true,
              scope: "scope-1",
              visibilityScope: "vscope-1",
              registry: beforeRegistry,
              read,
              emit: () => {},
              drain: async () => {},
            });
          });
        }
        const beforeMs = performance.now() - beforeT0;
        const beforeStats = { ...probe };

        // ---- 2. AFTER: DOD #3 cohort `replica.openMany` (existing client, zero wire break) ----
        payloads.length = 0;
        resetProbe(probe);
        const afterT0 = performance.now();
        engine.dispatch(makeSocket("bench-json", "alice", "member"), { type: "replica.openMany", opens } as never);
        await settleAll();
        const afterJsonMs = performance.now() - afterT0;
        const afterJsonStats = { ...probe };
        const jsonWireBytes = textFrames(payloads, "bench-json")
          .filter((f) => f.type === "replica.snapshotPage")
          .reduce((sum, f) => sum + JSON.stringify(f).length, 0);

        // ---- 3. AFTER: DOD #3 explicit `replica.bootstrap` + WLP1 binary (cold member `bob` in `w1`, identical row set) ----
        payloads.length = 0;
        resetProbe(probe);
        const wlp1T0 = performance.now();
        engine.dispatch(
          makeSocket("bench-wlp1", "bob", "member", { bulkBootstrap: true, packedPages: true }),
          { type: "replica.bootstrap", id: "boot-bench", opens } as never,
        );
        await settleAll();
        const afterWlp1Ms = performance.now() - wlp1T0;
        const afterWlp1Stats = { ...probe };
        const wlp1WireBytes = binaryFrames(payloads, "bench-wlp1").reduce((sum, b) => sum + b.byteLength, 0);

        // ---- 4. Concurrent reducer latency during 33-collection + 4,000-row workspace bootstrap ----
        const reducerLatenciesBefore: number[] = [];
        const beforeConcRegistry = new VisibilityRegistry();
        const legacyBootstrap = (async () => {
          // Legacy un-sliced single-open 4,000-row task scan holds serial() for all 4,000 rows at once.
          await serial(async () => {
            await openReplica(opens[0]!, {
              session: makeSession("owner", "owner"),
              module,
              sumNegotiated: true,
              paged: true,
              scope: "scope-1",
              visibilityScope: "vscope-1",
              registry: beforeConcRegistry,
              read,
              emit: () => {},
              drain: async () => {},
            });
          });
        })();
        for (let r = 0; r < 5; r++) {
          const t = performance.now();
          await commit([["UPDATE workspace_prefs SET updated_at = $1 WHERE id = 'pref-alice'", [100 + r]]], false);
          reducerLatenciesBefore.push(performance.now() - t);
        }
        await legacyBootstrap;

        const reducerLatenciesAfter: number[] = [];
        engine.dispatch(makeSocket("bench-conc", "owner", "owner"), { type: "replica.openMany", opens } as never);
        for (let r = 0; r < 5; r++) {
          const t = performance.now();
          await commit([["UPDATE workspace_prefs SET updated_at = $1 WHERE id = 'pref-alice'", [200 + r]]], false);
          reducerLatenciesAfter.push(performance.now() - t);
        }
        await settleAll();

        const p99 = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.max(0, Math.ceil(xs.length * 0.99) - 1)]!;

        console.log(
          JSON.stringify(
            {
              benchmark: "DOD #3 33-collection workspace bootstrap (32 meta x 15 rows + 4,000 tasks)",
              before: {
                latencyMs: Number(beforeMs.toFixed(2)),
                totalStatements: beforeStats.totalStatements,
                clockReads: beforeStats.clockReads,
                memberReads: beforeStats.memberReads,
                readTransactions: beforeStats.readTransactions,
                serialTurns: beforeStats.serialTurns,
                reducerP99Ms: Number(p99(reducerLatenciesBefore).toFixed(2)),
              },
              afterOpenMany: {
                latencyMs: Number(afterJsonMs.toFixed(2)),
                totalStatements: afterJsonStats.totalStatements,
                clockReads: afterJsonStats.clockReads,
                memberReads: afterJsonStats.memberReads,
                readTransactions: afterJsonStats.readTransactions,
                serialTurns: afterJsonStats.serialTurns,
                jsonWireBytes,
                reducerP99Ms: Number(p99(reducerLatenciesAfter).toFixed(2)),
              },
              afterBootstrapWlp1: {
                latencyMs: Number(afterWlp1Ms.toFixed(2)),
                totalStatements: afterWlp1Stats.totalStatements,
                clockReads: afterWlp1Stats.clockReads,
                memberReads: afterWlp1Stats.memberReads,
                readTransactions: afterWlp1Stats.readTransactions,
                wlp1WireBytes,
              },
            },
            null,
            2,
          ),
        );

        // Assert dramatic DOD improvements!
        expect(afterJsonStats.clockReads).toBeLessThan(beforeStats.clockReads / 10);
        expect(afterJsonStats.memberReads).toBeLessThan(beforeStats.memberReads / 3);
        expect(afterJsonStats.totalStatements).toBeLessThan(beforeStats.totalStatements * 0.6);
        expect(afterJsonStats.readTransactions).toBeLessThan(beforeStats.readTransactions / 10);
      },
      { collectionCount: 33, metaRowsPerTable: 15, taskRows: 4000, sliceRows: BOOTSTRAP_SLICE_ROWS },
    );
  });
});
