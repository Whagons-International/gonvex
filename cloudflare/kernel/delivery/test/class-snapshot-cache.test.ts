// DOD #2: Class-keyed binary SnapshotCache tests.
// Proves:
// 1. Two different members with the same visibility class share a SnapshotCache hit
//    (0 extra SQLite scan rows on the 2nd member's open, with caller's own id/scope/visibilityScope stamped).
// 2. Two members with different visibility classes NEVER share a cache entry (0 data leak across
//    roles, permissions, eqContext, and inSet principal/grant sets).
// 3. Cache invalidates immediately on any write to the target table or its permissionTables / members.
import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import { CaptureState, ChangeWake, directSql, installChangeFeed, invokeCaptured } from "../../capture/index.ts";
import type { TenantSession } from "../../session/ports.ts";
import { TenantStorage, type StorageSession } from "../../storage";
import { VisibilityRegistry } from "../../visibility";
import { parsePlan } from "../../visibility/plan.ts";
import { parseDefinition, type ReplicaModule } from "../definition.ts";
import { snapshotCache } from "../snapshot-cache.ts";
import { openReplica } from "../subscription.ts";

function makeSession(
  member: string,
  opts: { role?: string; permissions?: Record<string, boolean>; membershipRevision?: number } = {},
): TenantSession {
  return {
    identity: { projectId: "p", account: { id: `acct-${member}`, email: "", emailVerified: false, name: member, avatarUrl: "", provider: "" } },
    route: { projectId: "p", tenantId: "t-class", databaseUrl: "sqlite:///t.db" },
    member: {
      id: `m-${member}`,
      accountId: `acct-${member}`,
      status: "active",
      displayName: member,
      avatarUrl: "",
      role: opts.role ?? "member",
      permissions: opts.permissions ?? {},
      membershipRevision: opts.membershipRevision ?? 0,
    },
    admissionRevision: 0,
    delegation: null,
    developerSession: null,
    anonymous: false,
  };
}

const CLASS_MODULE: ReplicaModule = {
  projectId: "p",
  artifactHash: "h-class-cache",
  functions: new Map([
    ["tasks.byWorkspace", {
      path: "tasks.byWorkspace", kind: "query", delivery: "replica",
      replica: parseDefinition({ table: "tasks", key: "id", columns: ["id", "workspace_id", "owner_id", "title"], orderBy: "id", orderDirection: "asc", mode: "eager", maxRows: 10000 }),
    }],
    ["notes.byRoleOrOwner", {
      path: "notes.byRoleOrOwner", kind: "query", delivery: "replica",
      replica: parseDefinition({ table: "notes", key: "id", columns: ["id", "owner_id", "body"], orderBy: "id", orderDirection: "asc", mode: "eager", maxRows: 10000 }),
    }],
    ["secrets.byPermission", {
      path: "secrets.byPermission", kind: "query", delivery: "replica",
      replica: parseDefinition({ table: "secrets", key: "id", columns: ["id", "label"], orderBy: "id", orderDirection: "asc", mode: "eager", maxRows: 10000 }),
    }],
  ]),
  visibility: new Map([
    ["tasks", parsePlan({
      version: 2,
      table: "tasks",
      key: "id",
      permissionTables: ["workspace_members"],
      sets: {
        workspaces: {
          kind: "principal",
          table: "workspace_members",
          select: "workspace_id",
          joins: [],
          where: [{ table: "workspace_members", column: "member_id", context: "member.id" }],
        },
      },
      where: { operator: "inSet", column: "workspace_id", set: "workspaces" },
    })],
    ["notes", parsePlan({
      version: 2,
      table: "notes",
      key: "id",
      sets: {},
      where: {
        operator: "or",
        children: [
          { operator: "role", value: "admin" },
          { operator: "eqContext", column: "owner_id", context: "member.id" },
        ],
      },
    })],
    ["secrets", parsePlan({
      version: 2,
      table: "secrets",
      key: "id",
      sets: {},
      where: { operator: "permission", value: "canReadSecrets" },
    })],
  ]),
};

async function setupFixture(state: DurableObjectState) {
  const sql = directSql(state.storage.sql);
  state.storage.transactionSync(() => {
    installChangeFeed(sql);
    sql.run("CREATE TABLE members (id TEXT PRIMARY KEY, account_id TEXT, status TEXT, role TEXT, permissions JSON, membership_revision INTEGER NOT NULL DEFAULT 0)");
    sql.run("CREATE TABLE workspace_members (id TEXT PRIMARY KEY, workspace_id TEXT, member_id TEXT)");
    sql.run("CREATE TABLE tasks (id TEXT PRIMARY KEY, workspace_id TEXT, owner_id TEXT, title TEXT)");
    sql.run("CREATE TABLE notes (id TEXT PRIMARY KEY, owner_id TEXT, body TEXT)");
    sql.run("CREATE TABLE secrets (id TEXT PRIMARY KEY, label TEXT)");
    installChangeFeed(sql);
  });

  const storage = new TenantStorage(state.storage);
  const context = { state: new CaptureState(), wake: new ChangeWake() };
  const registry = new VisibilityRegistry();
  let cmd = 0;

  const commit = async (fn: (db: StorageSession) => void) => {
    const res = await invokeCaptured(storage, "reducer", { commandId: `cmd-${++cmd}` }, async (db) => {
      fn(db);
    }, context);
    if (!res.ok) throw res.error;
    return res.notice?.revision ?? 0;
  };

  const read = async <T>(body: (db: StorageSession) => T): Promise<T> => {
    const res = await storage.invoke("query", async (db) => body(db));
    if (!res.ok) throw res.error;
    return res.value;
  };

  const open = async (
    session: TenantSession,
    path: string,
    opts: { id?: string; scope?: string; visibilityScope?: string; paged?: boolean } = {},
  ) => {
    const rawFrames: string[] = [];
    const progress = { statements: 0, rowsRead: 0 };
    const sub = await openReplica(
      { id: opts.id ?? `sub-${session.member.id}`, path, args: {}, keys: [], hashes: {}, fullIntegrity: false },
      {
        session,
        module: CLASS_MODULE,
        sumNegotiated: true,
        paged: opts.paged ?? true,
        scope: opts.scope ?? `scope-${session.member.id}`,
        visibilityScope: opts.visibilityScope ?? `vscope-${session.member.id}`,
        registry,
        read,
        emit: (f) => rawFrames.push(...f),
        drain: async () => {},
        progress,
      },
    );
    const parsed = rawFrames.map((f) => JSON.parse(f));
    const pages = parsed.filter((f) => f.type === "replica.snapshotPage" || f.type === "replica.snapshot");
    const ready = parsed.find((f) => f.type === "replica.ready");
    const rows = pages.flatMap((p) => p.result ?? []);
    return { sub, pages, ready, rows, progress };
  };

  return { commit, open, registry };
}

describe("DOD #2 class-keyed binary SnapshotCache", () => {
  it("shares a SnapshotCache hit across two members in the same visibility class with 0 extra scan rows and stamps each member's envelope", async () => {
    await runInDurableObject(env.HELLO.getByName(`class-share-${crypto.randomUUID()}`), async (_inst, state) => {
      const f = await setupFixture(state);
      await f.commit((db) => {
        db.run("INSERT INTO members VALUES ('m-alice', 'acct-alice', 'active', 'member', '{}', 1)");
        db.run("INSERT INTO members VALUES ('m-carol', 'acct-carol', 'active', 'member', '{}', 9)");
        db.run("INSERT INTO workspace_members VALUES ('wm1', 'w1', 'm-alice'), ('wm2', 'w2', 'm-alice')");
        db.run("INSERT INTO workspace_members VALUES ('wm3', 'w1', 'm-carol'), ('wm4', 'w2', 'm-carol')");
        for (let i = 0; i < 40; i++) {
          const ws = i % 2 === 0 ? "w1" : "w2";
          db.run("INSERT INTO tasks VALUES ($1, $2, 'm-alice', $3)", [`t-${String(i).padStart(3, "0")}`, ws, `Task ${i}`]);
        }
        db.run("INSERT INTO tasks VALUES ('t-hidden', 'w3', 'm-other', 'Secret w3 task')");
      });

      const alice = makeSession("alice", { role: "member", membershipRevision: 1 });
      const carol = makeSession("carol", { role: "member", membershipRevision: 9 });

      const hitsBefore = snapshotCache.stats.hits;
      const missesBefore = snapshotCache.stats.misses;

      // 1st member (Alice): cold miss scans SQLite and populates binary SnapshotCache.
      const resAlice = await f.open(alice, "tasks.byWorkspace", { id: "alice-sub", scope: "scope-alice", visibilityScope: "vscope-alice", paged: true });
      expect(resAlice.sub).toBeDefined();
      expect(resAlice.rows).toHaveLength(40);
      expect(resAlice.progress.rowsRead).toBeGreaterThanOrEqual(40);
      expect(snapshotCache.stats.misses).toBe(missesBefore + 1);
      expect(resAlice.pages[0].id).toBe("alice-sub");
      expect(resAlice.pages[0].scope).toBe("scope-alice");
      expect(resAlice.pages[0].visibilityScope).toBe("vscope-alice");

      // 2nd member (Carol): SAME resolved visibility class (workspaces = {w1, w2}), DIFFERENT member.id / scope / membershipRevision -> HIT with 0 scan rows!
      const resCarol = await f.open(carol, "tasks.byWorkspace", { id: "carol-sub", scope: "scope-carol", visibilityScope: "vscope-carol", paged: true });
      expect(resCarol.sub).toBeDefined();
      expect(snapshotCache.stats.hits).toBe(hitsBefore + 1);
      expect(resCarol.progress.statements).toBe(0);
      expect(resCarol.progress.rowsRead).toBe(0);
      expect(resCarol.rows).toEqual(resAlice.rows);
      expect(resCarol.ready.digest).toBe(resAlice.ready.digest);
      // Envelopes are stamped with Carol's own id / scope / visibilityScope (never Alice's).
      expect(resCarol.pages[0].id).toBe("carol-sub");
      expect(resCarol.pages[0].scope).toBe("scope-carol");
      expect(resCarol.pages[0].visibilityScope).toBe("vscope-carol");
      expect(resCarol.pages[0].snapshotId).not.toBe(resAlice.pages[0].snapshotId);
    });
  });

  it("never shares cache entries across members with different visibility classes (inSet, role/eqContext, permission)", async () => {
    await runInDurableObject(env.HELLO.getByName(`class-isolate-${crypto.randomUUID()}`), async (_inst, state) => {
      const f = await setupFixture(state);
      await f.commit((db) => {
        db.run("INSERT INTO members VALUES ('m-admin1', 'acct-admin1', 'active', 'admin', '{\"canReadSecrets\":true}', 0)");
        db.run("INSERT INTO members VALUES ('m-admin2', 'acct-admin2', 'active', 'admin', '{\"canReadSecrets\":false}', 0)");
        db.run("INSERT INTO members VALUES ('m-bob', 'acct-bob', 'active', 'member', '{}', 0)");
        db.run("INSERT INTO members VALUES ('m-dave', 'acct-dave', 'active', 'member', '{}', 0)");
        db.run("INSERT INTO workspace_members VALUES ('wm1', 'w1', 'm-bob'), ('wm2', 'w2', 'm-bob')");
        db.run("INSERT INTO workspace_members VALUES ('wm3', 'w1', 'm-dave')");
        db.run("INSERT INTO tasks VALUES ('t1', 'w1', 'm-bob', 'W1 Task'), ('t2', 'w2', 'm-bob', 'W2 Confidential')");
        db.run("INSERT INTO notes VALUES ('n1', 'm-bob', 'Bob private note'), ('n2', 'm-dave', 'Dave private note')");
        db.run("INSERT INTO secrets VALUES ('s1', 'Top Secret')");
      });

      const admin1 = makeSession("admin1", { role: "admin", permissions: { canReadSecrets: true } });
      const admin2 = makeSession("admin2", { role: "admin", permissions: { canReadSecrets: false } });
      const bob = makeSession("bob", { role: "member" });
      const dave = makeSession("dave", { role: "member" });

      // 1. inSet isolation: Bob has {w1, w2}, Dave has {w1} -> Dave must NOT see t2!
      const bobTasks = await f.open(bob, "tasks.byWorkspace");
      expect(bobTasks.rows.map((r: { id: string }) => r.id)).toEqual(["t1", "t2"]);
      const hitsBeforeDave = snapshotCache.stats.hits;
      const daveTasks = await f.open(dave, "tasks.byWorkspace");
      expect(snapshotCache.stats.hits).toBe(hitsBeforeDave);
      expect(daveTasks.rows.map((r: { id: string }) => r.id)).toEqual(["t1"]);

      // 2. role OR eqContext: Admin1 and Admin2 share (role("admin") short-circuits OR to true!),
      //    while Bob and Dave (role="member") fall into eqContext(owner_id, member.id) and NEVER share!
      const a1Notes = await f.open(admin1, "notes.byRoleOrOwner");
      expect(a1Notes.rows.map((r: { id: string }) => r.id)).toEqual(["n1", "n2"]);
      const hitsBeforeA2 = snapshotCache.stats.hits;
      const a2Notes = await f.open(admin2, "notes.byRoleOrOwner");
      expect(snapshotCache.stats.hits).toBe(hitsBeforeA2 + 1);
      expect(a2Notes.progress.rowsRead).toBe(0);
      expect(a2Notes.rows.map((r: { id: string }) => r.id)).toEqual(["n1", "n2"]);

      const hitsBeforeBobNotes = snapshotCache.stats.hits;
      const bobNotes = await f.open(bob, "notes.byRoleOrOwner");
      expect(snapshotCache.stats.hits).toBe(hitsBeforeBobNotes);
      expect(bobNotes.rows.map((r: { id: string }) => r.id)).toEqual(["n1"]);

      const daveNotes = await f.open(dave, "notes.byRoleOrOwner");
      expect(snapshotCache.stats.hits).toBe(hitsBeforeBobNotes);
      expect(daveNotes.rows.map((r: { id: string }) => r.id)).toEqual(["n2"]);

      // 3. permission isolation: Admin1 has canReadSecrets=true, Admin2 has canReadSecrets=false -> NEVER share!
      const a1Secrets = await f.open(admin1, "secrets.byPermission");
      expect(a1Secrets.rows.map((r: { id: string }) => r.id)).toEqual(["s1"]);
      const hitsBeforeA2Secrets = snapshotCache.stats.hits;
      const a2Secrets = await f.open(admin2, "secrets.byPermission");
      expect(snapshotCache.stats.hits).toBe(hitsBeforeA2Secrets);
      expect(a2Secrets.rows).toEqual([]);
    });
  });

  it("invalidates immediately on any write to the target table or its permissionTables", async () => {
    await runInDurableObject(env.HELLO.getByName(`class-inval-${crypto.randomUUID()}`), async (_inst, state) => {
      const f = await setupFixture(state);
      await f.commit((db) => {
        db.run("INSERT INTO members VALUES ('m-alice', 'acct-alice', 'active', 'member', '{}', 0)");
        db.run("INSERT INTO members VALUES ('m-carol', 'acct-carol', 'active', 'member', '{}', 0)");
        db.run("INSERT INTO workspace_members VALUES ('wm1', 'w1', 'm-alice'), ('wm2', 'w2', 'm-alice')");
        db.run("INSERT INTO workspace_members VALUES ('wm3', 'w1', 'm-carol'), ('wm4', 'w2', 'm-carol')");
        db.run("INSERT INTO tasks VALUES ('t1', 'w1', 'm-alice', 'Initial'), ('t2', 'w2', 'm-alice', 'Second')");
      });

      const alice = makeSession("alice");
      const carol = makeSession("carol");

      // Populate cache with Alice, confirm Carol hits.
      await f.open(alice, "tasks.byWorkspace");
      const hits1 = snapshotCache.stats.hits;
      const hitCarol = await f.open(carol, "tasks.byWorkspace");
      expect(snapshotCache.stats.hits).toBe(hits1 + 1);
      expect(hitCarol.rows.map((r: { id: string }) => r.id)).toEqual(["t1", "t2"]);

      // 1. Write to target table `tasks` -> immediate invalidation!
      await f.commit((db) => {
        db.run("UPDATE tasks SET title = 'Updated' WHERE id = 't1'");
      });
      const hitsAfterTargetWrite = snapshotCache.stats.hits;
      const afterTarget = await f.open(carol, "tasks.byWorkspace");
      expect(snapshotCache.stats.hits).toBe(hitsAfterTargetWrite);
      expect(afterTarget.rows[0].title).toBe("Updated");

      // Re-confirm cache is warm again for Alice after Carol re-populated it.
      const hitsRewarm = snapshotCache.stats.hits;
      const rewarmAlice = await f.open(alice, "tasks.byWorkspace");
      expect(snapshotCache.stats.hits).toBe(hitsRewarm + 1);
      expect(rewarmAlice.progress.rowsRead).toBe(0);

      // 2. Write to permissionTable `workspace_members` (revoke w2 from Carol) -> immediate invalidation!
      await f.commit((db) => {
        db.run("DELETE FROM workspace_members WHERE id = 'wm4'");
      });
      const hitsAfterPermWrite = snapshotCache.stats.hits;
      const carolRevoked = await f.open(carol, "tasks.byWorkspace");
      expect(snapshotCache.stats.hits).toBe(hitsAfterPermWrite);
      expect(carolRevoked.rows.map((r: { id: string }) => r.id)).toEqual(["t1"]);

      // Alice's class ({w1, w2}) ALSO misses because `workspace_members` (a permissionTable) changed!
      const aliceAfterPermWrite = await f.open(alice, "tasks.byWorkspace");
      expect(snapshotCache.stats.hits).toBe(hitsAfterPermWrite);
      expect(aliceAfterPermWrite.rows.map((r: { id: string }) => r.id)).toEqual(["t1", "t2"]);
    });
  });
});
