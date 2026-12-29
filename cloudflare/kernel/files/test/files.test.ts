// K13 files in workerd: a real SQLite-backed tenant object, the /storage
// router and a local R2 bucket.
import { env, runInDurableObject, SELF } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import { type FilesSession, OWNER_REFUSED } from "../access";
import { filesConfigFromEnv, MAX_STORE_BYTES } from "../config";
import { encodeKey, objectKey, safeSegment } from "../keys";
import { ActionFiles, type FilesTenantRpc } from "../rpc";
import { rfc3339 } from "../schema";
import { proxySignature, proxyUrl } from "../signing";
import { presignUrl } from "../sigv4";
import { decodeStoreContent } from "../store";
import { TenantFiles, UPLOAD_COMPLETION_REJECTED, UPLOAD_RESERVATION_UNAVAILABLE } from "../tenant-files";
import { handleStorageRequest } from "../../../router/storage/index";
import type { TestFilesTenant } from "./worker";

const config = filesConfigFromEnv(env as unknown as Record<string, unknown>)!;
let tenants = 0;

interface Upload { fileId: string; url: string; method: string; headers: Record<string, string> }

function person(name: string, tenantId: string, extra: Partial<FilesSession> = {}): FilesSession {
  return { projectId: "proj", tenantId, accountId: `acct-${name}`, memberId: `mem-${name}`, ...extra };
}

/** A fresh tenant object and its people. */
function tenant() {
  const id = `t${++tenants}`;
  const stub = env.TENANT.getByName(id);
  const rpc = stub as unknown as FilesTenantRpc;
  const actions = new ActionFiles({ tenant: rpc, bucket: env.FILES, config });
  const as = (session: FilesSession) => ({
    call: (operation: string, payload?: unknown) => actions.call(session, operation, payload),
    fails: async (operation: string, payload?: unknown) => {
      try {
        await actions.call(session, operation, payload);
      } catch (error) {
        return String((error as Error).message);
      }
      throw new Error(`${operation} did not fail`);
    },
    readFile: (fileId: string, max = 1 << 20) => actions.readFile(session, fileId, max),
  });
  const within = <T>(run: (instance: TestFilesTenant, state: DurableObjectState) => T | Promise<T>) => runInDurableObject(stub, run);
  const rows = (sql: string, ...binds: SqlStorageValue[]) => within((_i, state) => state.storage.sql.exec(sql, ...binds).toArray());
  /** Reducer `ctx.storage.getMetadata` through K04's host, as `who`. */
  const reducerMetadata = (who: FilesSession, fileId: string) => within((instance) => instance.host.run({
    function: "files.metadata", kind: "reducer", args: { id: fileId }, now: 1792324800123,
    identity: {
      account: { id: who.accountId, email: "", name: "" },
      tenant: { id: who.tenantId, projectId: who.projectId, name: "" },
      member: { id: who.memberId, accountId: who.accountId, status: "active", role: "member", displayName: "", permissions: {} },
    },
    invocation: { channel: "ui", rootChannel: "ui", commandId: `cmd-${Math.random()}`, rootCommandId: "c", actorAccountId: who.accountId, actorMemberId: who.memberId },
  }));
  return { id, stub, rpc, as, rows, within, reducerMetadata, alice: person("alice", id), bob: person("bob", id) };
}

async function post(url: string, body: BodyInit, contentType = "application/octet-stream", method = "POST") {
  return SELF.fetch(url, { method, body, headers: { "content-type": contentType } });
}

const bytes = (text: string) => new TextEncoder().encode(text);
const PNG = bytes("\x89PNG-0123456789");

function stream(...chunks: Uint8Array[]): ReadableStream<Uint8Array> {
  return new ReadableStream({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(chunk);
      controller.close();
    },
  });
}

async function uploaded(t: ReturnType<typeof tenant>, who: FilesSession, options: Record<string, unknown> = {}, body: Uint8Array = PNG, contentType = "image/png") {
  const target = await t.as(who).call("generateUploadUrl", { contentType, size: body.byteLength, ...options }) as Upload;
  const response = await post(target.url, body, contentType);
  expect(response.status).toBe(200);
  expect(await response.json()).toEqual({ storageId: target.fileId });
  return target.fileId;
}

describe("signed proxy uploads", () => {
  it("refuses a declared length beyond the ticket reservation before creating an object", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 3, contentType: "text/plain" }) as Upload;
    const response = await SELF.fetch(target.url, {
      method: "POST",
      body: bytes("four"),
      headers: { "content-type": "text/plain", "content-length": "4" },
    });
    const responseBody = await response.text();
    expect([response.status, responseBody]).toEqual([413, "upload too large"]);
    const key = objectKey("proj", t.id, target.fileId);
    expect(await env.FILES.head(key)).toBeNull();
    expect(await t.rows("SELECT consumed_at FROM _gonvex_storage_uploads WHERE object_key = ?", key)).toEqual([{ consumed_at: null }]);
  });

  it.each([
    ["declared ceiling", 8],
    ["reservation ceiling", 3],
  ])("caps a known-length stream at its %s when Content-Length understates the actual bytes", async (_label, reservation) => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: reservation, contentType: "text/plain", visibility: "tenant" }) as Upload;
    const key = objectKey("proj", t.id, target.fileId);
    const response = await handleStorageRequest(new Request(target.url, {
      method: "POST",
      body: stream(bytes("ab"), bytes("cd")),
      headers: { "content-type": "text/plain", "content-length": "3" },
    }), { bucket: env.FILES, config, tenant: () => t.rpc });

    const responseBody = await response.text();
    expect([response.status, responseBody]).toEqual([413, "upload too large"]);
    expect(await env.FILES.head(key)).toBeNull();
    expect(await t.rows("SELECT status,size_bytes,checksum FROM _gonvex_files WHERE id=?", target.fileId)).toEqual([
      { status: "pending", size_bytes: reservation, checksum: "" },
    ]);
    expect(await t.rows("SELECT consumed_at,claimed_size_bytes FROM _gonvex_storage_uploads WHERE object_key=?", key)).toEqual([
      { consumed_at: null, claimed_size_bytes: null },
    ]);
    const download = await t.as(t.alice).call("generateDownloadUrl", { fileId: target.fileId }) as string;
    expect((await SELF.fetch(download)).status).toBe(404);
  });

  it("mints a ticketed POST URL, accepts it once and answers Rust's statuses and bodies", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: PNG.byteLength, contentType: "image/png", visibility: "tenant" }) as Upload;
    expect(target.method).toBe("POST");
    expect(target.headers).toEqual({ "Content-Type": "image/png" });
    expect(target.url).toMatch(new RegExp(`^https://gonvex\\.test/storage/proj/${t.id}/${target.fileId}\\?exp=\\d+&sig=[0-9a-f]{64}&upload=1$`));
    expect(target.fileId).toMatch(/^[0-9a-f]{32}$/);

    const first = await post(target.url, PNG, "image/png");
    expect(first.status).toBe(200);
    expect(first.headers.get("access-control-allow-origin")).toBe("*");
    expect(first.headers.get("access-control-allow-methods")).toBe("GET, POST, PUT, OPTIONS");
    expect(await first.json()).toEqual({ storageId: target.fileId });

    const second = await post(target.url, bytes("overwrite"), "image/png", "PUT");
    expect(second.status).toBe(409);
    expect(await second.json()).toEqual({ error: "upload already consumed" });
    const object = await env.FILES.get(objectKey("proj", t.id, target.fileId));
    expect(new Uint8Array(await object!.arrayBuffer())).toEqual(PNG);
  });

  it("accepts a smaller body, binds the reserved content type and finalizes the actual size", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 8, contentType: "text/plain", visibility: "tenant" }) as Upload;
    const response = await SELF.fetch(target.url, {
      method: "POST",
      body: bytes("abc"),
      headers: { "content-type": "text/plain", "content-length": "3" },
    });
    expect(response.status).toBe(200);
    const key = objectKey("proj", t.id, target.fileId);
    expect(await t.rows("SELECT status,size_bytes,content_type FROM _gonvex_files WHERE id=?", target.fileId)).toEqual([
      { status: "uploaded", size_bytes: 3, content_type: "text/plain" },
    ]);
    expect((await env.FILES.head(key))?.httpMetadata?.contentType).toBe("text/plain");
    expect(await t.rows("SELECT reserved_size_bytes,content_type,consumed_at IS NOT NULL AS consumed FROM _gonvex_storage_uploads WHERE object_key=?", key)).toEqual([
      { reserved_size_bytes: 8, content_type: "text/plain", consumed: 1 },
    ]);
  });

  it("refuses a content type that does not match the ticket without consuming it", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 3, contentType: "text/plain" }) as Upload;
    const refused = await post(target.url, bytes("abc"), "application/json");
    expect(refused.status).toBe(400);
    expect(await refused.json()).toEqual({ error: "upload content type does not match reservation" });
    expect(await t.rows("SELECT consumed_at FROM _gonvex_storage_uploads WHERE file_id=?", target.fileId)).toEqual([{ consumed_at: null }]);
    expect((await post(target.url, bytes("abc"), "text/plain")).status).toBe(200);
  });

  it("atomically refuses invalid type and declared size even when release is broken, without calling R2", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 3, contentType: "text/plain" }) as Upload;
    let releases = 0;
    let puts = 0;
    const tenantWithBrokenRelease = {
      filesClaimUpload: (...args: Parameters<FilesTenantRpc["filesClaimUpload"]>) => t.rpc.filesClaimUpload(...args),
      filesReleaseUpload: async () => { releases++; throw new Error("release unavailable"); },
    } as unknown as FilesTenantRpc;
    const bucket = { put: async () => { puts++; throw new Error("R2 must not be called"); } } as unknown as R2Bucket;
    const route = (request: Request) => handleStorageRequest(request, { bucket, config, tenant: () => tenantWithBrokenRelease });

    const badType = await route(new Request(target.url, {
      method: "POST", body: bytes("abc"), headers: { "content-type": "application/json", "content-length": "3" },
    }));
    expect(badType.status).toBe(400);
    expect(await badType.json()).toEqual({ error: "upload content type does not match reservation" });

    const tooLarge = await route(new Request(target.url, {
      method: "POST", body: bytes("four"), headers: { "content-type": "text/plain", "content-length": "4" },
    }));
    expect(tooLarge.status).toBe(413);
    expect(await tooLarge.text()).toBe("upload too large");
    expect({ releases, puts }).toEqual({ releases: 0, puts: 0 });
    expect(await t.rows("SELECT consumed_at,claimed_size_bytes FROM _gonvex_storage_uploads WHERE file_id=?", target.fileId)).toEqual([
      { consumed_at: null, claimed_size_bytes: null },
    ]);
  });

  it("caps an unknown-length stream at its ticket reservation before R2 sees it", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 3, contentType: "application/octet-stream" }) as Upload;
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(bytes("ab"));
        controller.enqueue(bytes("cd"));
        controller.close();
      },
    });
    const request = new Request(target.url, { method: "POST", body, headers: { "content-type": "application/octet-stream" } });
    expect(request.headers.get("content-length")).toBeNull();
    const response = await handleStorageRequest(request, { bucket: env.FILES, config, tenant: () => t.rpc });
    expect(response.status).toBe(413);
    expect(await env.FILES.head(objectKey("proj", t.id, target.fileId))).toBeNull();
    expect(await t.rows("SELECT consumed_at FROM _gonvex_storage_uploads WHERE file_id=?", target.fileId)).toEqual([{ consumed_at: null }]);
  });

  it("completion, HEAD finalization and download all reject an over-claim proxy object", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 3, contentType: "text/plain", visibility: "tenant" }) as Upload;
    const key = objectKey("proj", t.id, target.fileId);
    const claim = await t.rpc.filesClaimUpload(key, "text/plain", 3);
    expect(claim.ok).toBe(true);
    if (!claim.ok) throw new Error(claim.error);
    await env.FILES.put(key, bytes("four"), { httpMetadata: { contentType: "text/plain" } });

    expect(await t.within((instance) => {
      try {
        instance.files.completeUpload(key, claim.consumedAt, 4, "text/plain", "bad-etag");
      } catch (error) {
        return String((error as Error).message);
      }
      return "completed";
    })).toBe(UPLOAD_COMPLETION_REJECTED);
    const download = await t.as(t.alice).call("generateDownloadUrl", { fileId: target.fileId }) as string;
    expect((await SELF.fetch(download)).status).toBe(404);
    expect(await t.within(async (instance) => {
      try {
        await instance.files.metadata(t.alice, target.fileId, true);
      } catch (error) {
        return String((error as Error).message);
      }
      return "finalized";
    })).toBe("file is not uploaded");
    expect(await env.FILES.head(key)).toBeNull();
    expect(await t.rows("SELECT status,checksum FROM _gonvex_files WHERE id=?", target.fileId)).toEqual([{ status: "pending", checksum: "" }]);
  });

  it("serializes concurrent uses of the same ticket", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: PNG.byteLength, contentType: "image/png" }) as Upload;
    const responses = await Promise.all([post(target.url, PNG, "image/png"), post(target.url, PNG, "image/png")]);
    expect(responses.map(({ status }) => status).sort()).toEqual([200, 409]);
    expect(new Uint8Array(await (await env.FILES.get(objectKey("proj", t.id, target.fileId)))!.arrayBuffer())).toEqual(PNG);
  });

  it("does not let a ticket cross the tenant route boundary", async () => {
    const source = tenant();
    const other = tenant();
    const target = await source.as(source.alice).call("generateUploadUrl", { size: 3, contentType: "text/plain" }) as Upload;
    const exp = Math.floor(Date.now() / 1000) + 60;
    const foreignKey = objectKey("proj", other.id, target.fileId);
    const foreignUrl = await proxyUrl(config.publicUrl, config.secret, foreignKey, exp, { kind: "upload" });
    const response = await post(foreignUrl, bytes("abc"), "text/plain");
    expect(response.status).toBe(409);
    expect(await env.FILES.head(foreignKey)).toBeNull();
    expect((await post(target.url, bytes("abc"), "text/plain")).status).toBe(200);
  });

  it("refuses bad, expired and download signatures, and a ticket whose file was deleted", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: PNG.byteLength, contentType: "application/octet-stream" }) as Upload;
    const url = new URL(target.url);
    const tampered = target.url.replace(/sig=([0-9a-f])/, (_m, c: string) => `sig=${c === "0" ? "1" : "0"}`);
    for (const bad of [tampered, target.url.replace("&upload=1", ""), target.url.replace(/exp=\d+/, "exp=1")]) {
      const response = await post(bad, PNG);
      expect(response.status).toBe(403);
      expect(await response.text()).toBe("invalid or expired storage signature");
    }
    // A download-scope signature is not an upload signature.
    const key = decodeURIComponent(url.pathname.slice("/storage/".length));
    const exp = Number(url.searchParams.get("exp"));
    const downloadSigned = `https://gonvex.test/storage/${encodeKey(key)}?exp=${exp}&sig=${await proxySignature(config.secret, key, exp, { kind: "download" })}&upload=1`;
    expect((await post(downloadSigned, PNG)).status).toBe(403);

    await t.as(t.alice).call("delete", { fileId: target.fileId });
    const gone = await post(target.url, PNG);
    expect(gone.status).toBe(409);
    expect(await gone.json()).toEqual({ error: "upload already consumed" });
  });

  it("releases the claim when the conditional PUT fails", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: PNG.byteLength, contentType: "application/octet-stream" }) as Upload;
    const key = objectKey("proj", t.id, target.fileId);
    await env.FILES.put(key, bytes("already there"));
    const response = await post(target.url, PNG);
    expect(response.status).toBe(409);
    expect(await response.json()).toEqual({ error: "upload already consumed" });
    expect(await t.rows("SELECT consumed_at FROM _gonvex_storage_uploads WHERE object_key = ?", key)).toEqual([{ consumed_at: null }]);
    expect(await (await env.FILES.get(key))!.text()).toBe("already there");
  });

  it("releases the claim when R2 fails", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 3, contentType: "text/plain" }) as Upload;
    const failingBucket = { put: async () => { throw new Error("R2 unavailable"); } } as unknown as R2Bucket;
    const response = await handleStorageRequest(
      new Request(target.url, { method: "POST", body: bytes("abc"), headers: { "content-type": "text/plain" } }),
      { bucket: failingBucket, config, tenant: () => t.rpc },
    );
    expect(response.status).toBe(502);
    expect(await response.json()).toEqual({ error: "R2 unavailable" });
    expect(await t.rows("SELECT consumed_at FROM _gonvex_storage_uploads WHERE file_id=?", target.fileId)).toEqual([{ consumed_at: null }]);
  });

  it("migrates legacy tickets explicitly and refuses one without a reservation", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 3, contentType: "text/plain" }) as Upload;
    const key = objectKey("proj", t.id, target.fileId);
    await t.within((_instance, state) => {
      state.storage.sql.exec("DROP TABLE _gonvex_storage_uploads");
      state.storage.sql.exec(`CREATE TABLE _gonvex_storage_uploads (
        object_key TEXT PRIMARY KEY, project_id TEXT NOT NULL DEFAULT '', file_id TEXT NOT NULL DEFAULT '', consumed_at INTEGER
      )`);
      state.storage.sql.exec("INSERT INTO _gonvex_storage_uploads(object_key,project_id,file_id) VALUES(?,?,?)", key, "proj", target.fileId);
      new TenantFiles({
        sql: state.storage.sql,
        transactionSync: (closure) => state.storage.transactionSync(closure),
        bucket: env.FILES,
        config,
      }).ensureSchema();
    });
    expect(await t.rows("SELECT name FROM pragma_table_info('_gonvex_storage_uploads') WHERE name IN ('reserved_size_bytes','content_type','claimed_size_bytes') ORDER BY name")).toEqual([
      { name: "claimed_size_bytes" }, { name: "content_type" }, { name: "reserved_size_bytes" },
    ]);
    const response = await post(target.url, bytes("abc"), "text/plain");
    expect(response.status).toBe(409);
    expect(await response.json()).toEqual({ error: UPLOAD_RESERVATION_UNAVAILABLE });
    expect(await env.FILES.head(key)).toBeNull();
  });

  /** A file as the first K13 version left it: the ticket table without the added columns, then this version's migration. */
  async function uploadedBeforeReservations(t: ReturnType<typeof tenant>, visibility: "tenant" | "private" = "tenant") {
    const fileId = crypto.randomUUID().replaceAll("-", "");
    const key = objectKey("proj", t.id, fileId);
    await env.FILES.put(key, PNG, { httpMetadata: { contentType: "image/png" } });
    await t.within((_instance, state) => {
      const { sql } = state.storage;
      sql.exec("DROP TABLE _gonvex_storage_uploads");
      sql.exec(`CREATE TABLE _gonvex_storage_uploads (
        object_key TEXT PRIMARY KEY, project_id TEXT NOT NULL DEFAULT '', file_id TEXT NOT NULL DEFAULT '', consumed_at INTEGER
      )`);
      sql.exec("INSERT INTO _gonvex_storage_uploads(object_key,project_id,file_id,consumed_at) VALUES(?,?,?,?)", key, "proj", fileId, 1_792_000_000_000);
      sql.exec(
        `INSERT INTO _gonvex_files (id,tenant_id,owner_id,bucket,object_key,content_type,size_bytes,checksum,visibility,status,uploaded_at)
         VALUES (?,?,?,?,?,?,?,?,?,'uploaded',?)`,
        fileId, t.id, t.alice.memberId, config.bucket, key, "image/png", PNG.byteLength, "etag", visibility, 1_792_000_000_500,
      );
      new TenantFiles({
        sql,
        transactionSync: (closure) => state.storage.transactionSync(closure),
        bucket: env.FILES,
        config,
      }).ensureSchema();
    });
    expect(await t.rows("SELECT reserved_size_bytes,content_type,claimed_size_bytes FROM _gonvex_storage_uploads WHERE object_key=?", key)).toEqual([
      { reserved_size_bytes: null, content_type: null, claimed_size_bytes: null },
    ]);
    const url = await t.as(t.alice).call("generateDownloadUrl", { fileId }) as string;
    return { fileId, key, url };
  }

  it("downloads a file whose upload finished before tickets carried a reservation", async () => {
    const t = tenant();
    const { fileId, url } = await uploadedBeforeReservations(t);
    const response = await SELF.fetch(url);
    expect(response.status).toBe(200);
    expect(response.headers.get("content-type")).toBe("image/png");
    expect(new Uint8Array(await response.arrayBuffer())).toEqual(PNG);
    // Reading does not reopen the upload: the same key still refuses a second body.
    const key = objectKey("proj", t.id, fileId);
    const upload = await proxyUrl(config.publicUrl, config.secret, key, Math.floor(Date.now() / 1000) + 60, { kind: "upload" });
    expect((await post(upload, PNG, "image/png")).status).toBe(409);
  });

  it("keeps the signature, expiry and owner checks for such a file", async () => {
    const t = tenant();
    const { key, url } = await uploadedBeforeReservations(t, "private");
    const owned = await SELF.fetch(url);
    expect(owned.status).toBe(200);
    expect(new Uint8Array(await owned.arrayBuffer())).toEqual(PNG);
    const exp = Math.floor(Date.now() / 1000) + 60;
    const unbound = await proxyUrl(config.publicUrl, config.secret, key, exp, { kind: "download" });
    const otherOwner = await proxyUrl(config.publicUrl, config.secret, key, exp, { kind: "private", ownerId: t.bob.memberId });
    const expired = await proxyUrl(config.publicUrl, config.secret, key, 1, { kind: "private", ownerId: t.alice.memberId });
    for (const refused of [unbound, otherOwner, expired]) expect((await SELF.fetch(refused)).status).toBe(403);
  });

  it.each([
    ["only a reserved size", "UPDATE _gonvex_storage_uploads SET reserved_size_bytes=1024 WHERE file_id=?"],
    ["only a content type", "UPDATE _gonvex_storage_uploads SET content_type='image/png' WHERE file_id=?"],
    ["only a claimed size", "UPDATE _gonvex_storage_uploads SET claimed_size_bytes=1024 WHERE file_id=?"],
    ["no claimed size", "UPDATE _gonvex_storage_uploads SET reserved_size_bytes=1024,content_type='image/png' WHERE file_id=?"],
    ["no content type", "UPDATE _gonvex_storage_uploads SET reserved_size_bytes=1024,claimed_size_bytes=1024 WHERE file_id=?"],
    ["no reserved size", "UPDATE _gonvex_storage_uploads SET content_type='image/png',claimed_size_bytes=1024 WHERE file_id=?"],
    ["an unconsumed ticket", "UPDATE _gonvex_storage_uploads SET consumed_at=NULL WHERE file_id=?"],
    ["a pending file", "UPDATE _gonvex_files SET status='pending' WHERE id=?"],
    ["a deleted file", "UPDATE _gonvex_files SET deleted_at=1 WHERE id=?"],
  ])("refuses the download of an old upload with %s", async (_label, change) => {
    const t = tenant();
    const { fileId, url } = await uploadedBeforeReservations(t);
    await t.rows(change, fileId);
    const response = await SELF.fetch(url);
    expect(response.status).toBe(404);
    expect(await response.text()).toBe("object not found");
  });

  it("answers OPTIONS preflights only for valid upload signatures", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 1, contentType: "application/octet-stream" }) as Upload;
    const ok = await SELF.fetch(target.url, { method: "OPTIONS" });
    expect(ok.status).toBe(204);
    expect(ok.headers.get("access-control-allow-headers")).toBe("Content-Type");
    expect(ok.headers.get("access-control-max-age")).toBe("600");
    const bad = await SELF.fetch(target.url.replace("&upload=1", ""), { method: "OPTIONS" });
    expect(bad.status).toBe(403);
  });

  it("rejects a malformed query before the handler, as axum does", async () => {
    const cases: [string, string][] = [
      ["https://gonvex.test/storage/p/t/f?sig=x", "Failed to deserialize query string: missing field `exp`"],
      ["https://gonvex.test/storage/p/t/f?exp=1", "Failed to deserialize query string: missing field `sig`"],
      ["https://gonvex.test/storage/p/t/f?exp=soon&sig=x", "Failed to deserialize query string: exp: invalid digit found in string"],
      ["https://gonvex.test/storage/p/t/f?exp=1&sig=x&upload=300", "Failed to deserialize query string: upload: number too large to fit in target type"],
    ];
    for (const [url, message] of cases) {
      const response = await SELF.fetch(url);
      expect(response.status).toBe(400);
      expect(await response.text()).toBe(message);
      expect(response.headers.get("access-control-allow-origin")).toBeNull();
    }
  });

  it("refuses a declared upload over 128 MiB and a body over 128 MiB", async () => {
    const t = tenant();
    expect(await t.as(t.alice).fails("generateUploadUrl", { size: (128 << 20) + 1 })).toBe("upload too large");
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 1, contentType: "application/octet-stream" }) as Upload;
    const response = await handleStorageRequest(new Request(target.url, {
      method: "POST", body: stream(bytes("x")),
      headers: { "content-type": "application/octet-stream", "content-length": String((128 << 20) + 1) },
    }), { bucket: env.FILES, config, tenant: () => t.rpc });
    expect(response.status).toBe(413);
    expect(await response.text()).toBe("upload too large");
  });
});

// BUG-6 (walkthrough 2026-11-17): the browser request shapes of a signed
// /storage URL fetched from the app origin. See
// docs/cloudflare/verification/BUG-6-storage-fetch-triage.md.
describe("signed storage from a browser origin (BUG-6)", () => {
  const origin = "http://devcopy-stg1117-11.localhost:41784";
  const cors = (url: string, init: RequestInit = {}) => SELF.fetch(url, {
    ...init,
    headers: { origin, "sec-fetch-mode": "cors", "sec-fetch-site": "cross-site", ...(init.headers as Record<string, string> | undefined) },
  });

  it("allows the upload preflight a browser sends and still checks the upload signature", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 1, contentType: "image/png", visibility: "tenant" }) as Upload;
    const preflight = await cors(target.url, {
      method: "OPTIONS",
      headers: { "access-control-request-method": "POST", "access-control-request-headers": "content-type" },
    });
    expect(preflight.status).toBe(204);
    expect(Object.fromEntries(preflight.headers)).toMatchObject({
      "access-control-allow-origin": "*",
      "access-control-allow-methods": "GET, POST, PUT, OPTIONS",
      "access-control-allow-headers": "Content-Type",
      "access-control-max-age": "600",
    });
    const tampered = target.url.replace(/sig=([0-9a-f])/, (_m, c: string) => `sig=${c === "0" ? "1" : "0"}`);
    const refused = await cors(tampered, { method: "OPTIONS", headers: { "access-control-request-method": "POST" } });
    expect(refused.status).toBe(403);
    expect(await refused.text()).toBe("invalid or expired storage signature");
  });

  it("serves a simple cross-origin GET of a valid download URL without a preflight, and refuses a tampered one", async () => {
    const t = tenant();
    const fileId = await uploaded(t, t.alice, { visibility: "tenant" });
    const url = await t.as(t.alice).call("getUrl", { fileId }) as string;

    // fetch(url) from the page: a CORS-mode simple GET. `*` without
    // Allow-Credentials is readable by credentials "omit" and "same-origin".
    const ok = await cors(url);
    expect(ok.status).toBe(200);
    expect(ok.headers.get("access-control-allow-origin")).toBe("*");
    expect(ok.headers.get("access-control-allow-credentials")).toBeNull();
    expect(new Uint8Array(await ok.arrayBuffer())).toEqual(PNG);

    // The signature is still checked on the actual GET, and the refusal is
    // readable cross-origin (a 403, not a network error).
    for (const bad of [
      url.replace(/sig=([0-9a-f])/, (_m, c: string) => `sig=${c === "0" ? "1" : "0"}`),
      url.replace(/sig=[0-9a-f]+/, "sig="),
      url.replace(/exp=\d+/, "exp=1"),
    ]) {
      const refused = await cors(bad);
      expect(refused.status).toBe(403);
      expect(refused.headers.get("access-control-allow-origin")).toBe("*");
      expect(await refused.text()).toBe("invalid or expired storage signature");
    }

    // A browser never preflights that GET. A hand-made GET preflight on a
    // download URL is 403, exactly as Rust (lib.rs storage_options) and
    // staging answer it; the actual GET above does not depend on it.
    const getPreflight = await cors(url, { method: "OPTIONS", headers: { "access-control-request-method": "GET" } });
    expect(getPreflight.status).toBe(403);
    expect(getPreflight.headers.get("access-control-allow-origin")).toBe("*");
    expect(await getPreflight.text()).toBe("invalid or expired storage signature");
  });
});

describe("signed downloads", () => {
  it("streams the object with Rust's headers, the inline allowlist and range requests", async () => {
    const t = tenant();
    const fileId = await uploaded(t, t.alice, { visibility: "tenant" });
    const url = await t.as(t.alice).call("getUrl", { fileId }) as string;
    expect(url).toMatch(new RegExp(`^https://gonvex\\.test/storage/proj/${t.id}/${fileId}\\?exp=\\d+&sig=[0-9a-f]{64}$`));

    const full = await SELF.fetch(url);
    expect(full.status).toBe(200);
    expect(new Uint8Array(await full.arrayBuffer())).toEqual(PNG);
    const headers = Object.fromEntries(full.headers);
    expect(headers).toMatchObject({
      "accept-ranges": "bytes",
      "content-length": String(PNG.byteLength),
      "content-type": "image/png",
      "content-disposition": "inline",
      "x-content-type-options": "nosniff",
      "content-security-policy": "default-src 'none'; base-uri 'none'",
      "cache-control": "private, max-age=300",
      "access-control-allow-origin": "*",
    });
    expect(headers["etag"]).toMatch(/^"[0-9a-f]{32}"$/);
    expect(new Date(headers["last-modified"]!).getTime()).toBeGreaterThan(0);

    const part = await SELF.fetch(url, { headers: { range: "bytes=2-5" } });
    expect(part.status).toBe(206);
    expect(part.headers.get("content-range")).toBe(`bytes 2-5/${PNG.byteLength}`);
    expect(part.headers.get("content-length")).toBe("4");
    expect(new Uint8Array(await part.arrayBuffer())).toEqual(PNG.slice(2, 6));

    const tail = await SELF.fetch(url, { headers: { range: "bytes=-3" } });
    expect(tail.status).toBe(206);
    expect(tail.headers.get("content-range")).toBe(`bytes ${PNG.byteLength - 3}-${PNG.byteLength - 1}/${PNG.byteLength}`);
    expect(new Uint8Array(await tail.arrayBuffer())).toEqual(PNG.slice(-3));

    const open = await SELF.fetch(url, { headers: { range: "bytes=10-" } });
    expect(open.status).toBe(206);
    expect(new Uint8Array(await open.arrayBuffer())).toEqual(PNG.slice(10));

    const head = await SELF.fetch(url, { method: "HEAD" });
    expect(head.status).toBe(200);
    expect(head.headers.get("content-length")).toBe(String(PNG.byteLength));
    expect(await head.text()).toBe("");
  });

  it("downloads everything outside the allowlist as an opaque, sandboxed attachment", async () => {
    const t = tenant();
    for (const type of ["text/html", "image/svg+xml", "application/xml", "text/plain; charset=utf-8"]) {
      const fileId = await uploaded(t, t.alice, { visibility: "tenant" }, bytes("<script>alert(1)</script>"), type);
      const response = await SELF.fetch(await t.as(t.alice).call("generateDownloadUrl", { fileId, ttlMs: 60_000 }) as string);
      expect(response.headers.get("content-type")).toBe("application/octet-stream");
      expect(response.headers.get("content-disposition")).toBe("attachment");
      expect(response.headers.get("content-security-policy")).toBe("sandbox; default-src 'none'; base-uri 'none'");
      await response.arrayBuffer();
    }
    const pdf = await uploaded(t, t.alice, { visibility: "tenant" }, bytes("%PDF-1.7"), "Application/PDF; x=y");
    const response = await SELF.fetch(await t.as(t.alice).call("getUrl", { fileId: pdf }) as string);
    expect(response.headers.get("content-type")).toBe("application/pdf");
    expect(response.headers.get("content-disposition")).toBe("inline");
    await response.arrayBuffer();
  });

  it("refuses an upload signature, a bad signature and an expired URL; a deleted file is 404", async () => {
    const t = tenant();
    const fileId = await uploaded(t, t.alice, { visibility: "tenant" });
    const url = await t.as(t.alice).call("getUrl", { fileId }) as string;
    for (const bad of [`${url}&upload=1`, url.replace(/sig=[0-9a-f]{4}/, "sig=abcd"), url.replace(/exp=\d+/, "exp=100"), url.replace(/sig=[0-9a-f]+/, "sig=")]) {
      const response = await SELF.fetch(bad);
      expect(response.status).toBe(403);
      expect(await response.text()).toBe("invalid or expired storage signature");
    }
    // TTLs are clamped like a presign: at most 7 days.
    const long = new URL(await t.as(t.alice).call("generateDownloadUrl", { fileId, ttlMs: 10 * 365 * 86_400_000 }) as string);
    expect(Number(long.searchParams.get("exp")) - Math.floor(Date.now() / 1000)).toBeLessThanOrEqual(604_800);

    expect(await t.as(t.alice).call("delete", { fileId })).toBeNull();
    expect(await env.FILES.head(objectKey("proj", t.id, fileId))).toBeNull();
    const gone = await SELF.fetch(url);
    expect(gone.status).toBe(404);
    expect(await gone.text()).toBe("object not found");
    expect(await t.as(t.alice).fails("getMetadata", { fileId })).toBe("file not found");
  });

  it("answers 404 for a signed key that no tenant row backs, and a missing object", async () => {
    const t = tenant();
    const exp = Math.floor(Date.now() / 1000) + 60;
    const orphan = await proxyUrl(config.publicUrl, config.secret, `proj/${t.id}/${"0".repeat(32)}`, exp, { kind: "download" });
    expect((await SELF.fetch(orphan)).status).toBe(404);
    const unroutable = await proxyUrl(config.publicUrl, config.secret, "no-tenant-segment", exp, { kind: "download" });
    expect((await SELF.fetch(unroutable)).status).toBe(404);
    const fileId = await uploaded(t, t.alice, { visibility: "tenant" });
    await env.FILES.delete(objectKey("proj", t.id, fileId));
    const missing = await SELF.fetch(await t.as(t.alice).call("getUrl", { fileId }) as string);
    expect(missing.status).toBe(404);
    expect(await missing.text()).toBe("object not found");
  });
});

describe("IB1: a private file is refused to a non-owner on every route", () => {
  it("getUrl, generateDownloadUrl, getMetadata, delete, the Reducer, the sandbox read and the proxy", async () => {
    const t = tenant();
    const fileId = await uploaded(t, t.alice); // no visibility: private, owner = alice's account
    const owner = await t.as(t.alice).call("getMetadata", { fileId }) as Record<string, unknown>;
    expect(owner).toMatchObject({ visibility: "private", ownerId: "acct-alice", status: "uploaded" });

    for (const [operation, payload] of [["getUrl", { fileId }], ["generateDownloadUrl", { fileId, ttlMs: 1000 }], ["getMetadata", { fileId }], ["delete", { fileId }]] as const) {
      expect(await t.as(t.bob).fails(operation, payload)).toBe("file not found");
    }
    const reducer = await t.reducerMetadata(t.bob, fileId);
    expect(reducer.ok).toBe(false);
    expect(reducer.error?.message).toContain("host call failed: storage host call failed [host_call_failed]: file not found");
    await expect(t.as(t.bob).readFile(fileId)).rejects.toThrow("file not found");
    // A system principal (no account) is not exempt on reads either.
    expect(await t.as({ ...t.bob, accountId: "", memberId: "", system: true }).fails("getMetadata", { fileId })).toBe("file not found");

    // The proxy: a URL signed without the owner check (the plain download scope Rust uses for every file,
    // and the operator listing mints) does not open a private file. The owner's own URL does.
    const exp = Math.floor(Date.now() / 1000) + 600;
    const key = objectKey("proj", t.id, fileId);
    const unchecked = await proxyUrl(config.publicUrl, config.secret, key, exp, { kind: "download" });
    expect((await SELF.fetch(unchecked)).status).toBe(403);
    const forOther = await proxyUrl(config.publicUrl, config.secret, key, exp, { kind: "private", ownerId: "acct-bob" });
    expect((await SELF.fetch(forOther)).status).toBe(403);
    const mine = await SELF.fetch(await t.as(t.alice).call("generateDownloadUrl", { fileId, ttlMs: 60_000 }) as string);
    expect(mine.status).toBe(200);
    expect(new Uint8Array(await mine.arrayBuffer())).toEqual(PNG);

    // The owner still reaches it everywhere, and the file survived bob's delete.
    expect((await t.reducerMetadata(t.alice, fileId)).ok).toBe(true);
    expect((await t.as(t.alice).readFile(fileId)).bytes).toEqual(PNG);
    expect(await env.FILES.head(key)).not.toBeNull();
    expect(await t.as(t.alice).call("delete", { fileId })).toBeNull();
  });

  it("treats the caller's Member id as the caller (Whagons writes ownerId: ctx.member.id)", async () => {
    const t = tenant();
    const fileId = await uploaded(t, t.alice, { ownerId: "mem-alice", visibility: "private" });
    expect(await t.as(t.alice).call("getMetadata", { fileId })).toMatchObject({ ownerId: "mem-alice" });
    expect(await t.as(t.bob).fails("getUrl", { fileId })).toBe("file not found");
    expect((await t.reducerMetadata(t.bob, fileId)).ok).toBe(false);
    expect((await t.reducerMetadata(t.alice, fileId)).ok).toBe(true);
  });

  it("refuses an ownerId that names someone else, except for a system principal", async () => {
    const t = tenant();
    for (const ownerId of ["acct-bob", "mem-bob", "calling-recording:call-1"]) {
      expect(await t.as(t.alice).fails("generateUploadUrl", { ownerId, size: 1, contentType: "application/octet-stream" })).toBe(OWNER_REFUSED);
      expect(await t.as(t.alice).fails("store", { contentBase64: "AA==", ownerId })).toBe(OWNER_REFUSED);
    }
    expect(await t.rows("SELECT count(*) AS n FROM _gonvex_files")).toEqual([{ n: 0 }]);
    const system: FilesSession = { projectId: "proj", tenantId: t.id, accountId: "", memberId: "", system: true };
    const stored = await t.as(system).call("store", { contentBase64: "AA==", ownerId: "acct-bob" }) as Record<string, unknown>;
    // As in Rust, a caller with no account stores `tenant` files.
    expect(stored).toMatchObject({ ownerId: "acct-bob", visibility: "tenant" });
  });

  it("lets every tenant caller read tenant and public files, and stores anonymous files as tenant with no owner", async () => {
    const t = tenant();
    const shared = await uploaded(t, t.alice, { visibility: "tenant" });
    expect(await t.as(t.bob).call("getMetadata", { fileId: shared })).toMatchObject({ visibility: "tenant", ownerId: "acct-alice" });
    const open = await uploaded(t, t.alice, { visibility: "public" });
    expect((await SELF.fetch(await t.as(t.bob).call("getUrl", { fileId: open }) as string)).status).toBe(200);
    const anonymous: FilesSession = { projectId: "proj", tenantId: t.id, accountId: "", memberId: "" };
    const target = await t.as(anonymous).call("generateUploadUrl", { visibility: "private", ownerId: "acct-alice", size: 1, contentType: "application/octet-stream" }) as Upload;
    const metadata = await t.as(t.bob).call("getMetadata", { fileId: target.fileId }) as Record<string, unknown>;
    expect(metadata["visibility"]).toBe("tenant");
    expect("ownerId" in metadata).toBe(false);
  });
});

// X11b (contract-changes/0091): the dev-only remap of P03-copied file rows.
// The gate lives in the caller (AssemblyTenant and the operator route); this
// is the rewrite itself on a real tenant object.
describe("dev remap of P03-copied file rows (X11b)", () => {
  const STAGING = "tenant_source";
  const seed = (t: ReturnType<typeof tenant>, id: string, tenantId: string, status = "uploaded", project = "01f19dd6-122c-61f8-86fa-36f692a428d4") => t.rows(
    "INSERT INTO _gonvex_files (id,tenant_id,owner_id,bucket,object_key,visibility,status,size_bytes) VALUES (?,?,?,?,?,'tenant',?,3)",
    id, tenantId, "mem-alice", "whagons-staging", `${project}/${tenantId}/${id}`, status,
  );
  const remap = (t: ReturnType<typeof tenant>, fromTenantId: string, dryRun = false, projectId = "proj") =>
    t.within((instance) => instance.files.remapTenant({ fromTenantId, tenantId: t.id, projectId, dryRun }));

  it("rewrites tenant_id, object_key and bucket as a native upload would, once, and the batch then resolves", async () => {
    const t = tenant();
    const native = await uploaded(t, t.alice, { visibility: "tenant" });
    const [a, b, other] = ["a".repeat(32), "b".repeat(32), "d".repeat(32)];
    await seed(t, a, STAGING);
    await seed(t, b, STAGING, "pending");
    await t.rows("INSERT INTO _gonvex_storage_uploads (object_key,project_id,file_id) VALUES (?,?,?)", `stg/${STAGING}/${b}`, "stg", b);
    await seed(t, other, "tenant_third");
    expect(await t.as(t.alice).fails("getMetadata", { fileId: a })).toBe("file not found");

    const counts = { fromTenantId: STAGING, tenantId: t.id, projectId: "proj", bucket: "gonvex-cf-dev-files-test" };
    expect(await remap(t, STAGING, true)).toEqual({ ...counts, dryRun: true, matched: 2, remapped: 0, remaining: 2, native: 1, otherTenants: 1, total: 4 });
    expect(await t.rows("SELECT count(*) AS n FROM _gonvex_files WHERE tenant_id = ?", STAGING)).toEqual([{ n: 2 }]);

    expect(await remap(t, STAGING)).toEqual({ ...counts, dryRun: false, matched: 2, remapped: 2, remaining: 0, native: 3, otherTenants: 1, total: 4 });
    expect(await t.rows("SELECT id,tenant_id,object_key,bucket,status,size_bytes FROM _gonvex_files WHERE id IN (?,?) ORDER BY id", a, b)).toEqual([
      { id: a, tenant_id: t.id, object_key: objectKey("proj", t.id, a), bucket: "gonvex-cf-dev-files-test", status: "uploaded", size_bytes: 3 },
      { id: b, tenant_id: t.id, object_key: objectKey("proj", t.id, b), bucket: "gonvex-cf-dev-files-test", status: "pending", size_bytes: 3 },
    ]);
    expect(await t.rows("SELECT object_key,project_id FROM _gonvex_storage_uploads WHERE file_id = ?", b)).toEqual([{ object_key: objectKey("proj", t.id, b), project_id: "proj" }]);
    expect(await t.rows("SELECT tenant_id,bucket FROM _gonvex_files WHERE id = ?", other)).toEqual([{ tenant_id: "tenant_third", bucket: "whagons-staging" }]);

    // Idempotent: nothing left under the old id.
    expect(await remap(t, STAGING)).toEqual({ ...counts, dryRun: false, matched: 0, remapped: 0, remaining: 0, native: 3, otherTenants: 1, total: 4 });

    // The BUG-7b batch now resolves per item: a URL for every id; bytes where the blob exists, 404 where it does not.
    await env.FILES.put(objectKey("proj", t.id, a), bytes("abc"));
    const urls: Record<string, string> = {};
    for (const id of [native, a, b]) {
      expect(await t.as(t.bob).call("getMetadata", { fileId: id })).toMatchObject({ tenantId: t.id, visibility: "tenant" });
      urls[id] = await t.as(t.bob).call("generateDownloadUrl", { fileId: id, ttlMs: 600_000 }) as string;
    }
    expect(await (await SELF.fetch(urls[a]!)).text()).toBe("abc");
    expect((await SELF.fetch(urls[native]!)).status).toBe(200);
    expect((await SELF.fetch(urls[b]!)).status).toBe(404);
  });

  it("refuses an empty or identical source id and an unknown project, and writes nothing", async () => {
    const t = tenant();
    await uploaded(t, t.alice, { visibility: "tenant" });
    await expect(remap(t, "  ")).rejects.toThrow("fromTenantId is required");
    await expect(remap(t, t.id)).rejects.toThrow("fromTenantId must differ from the tenant's own id");
    await expect(remap(t, STAGING, false, "")).rejects.toThrow("tenant has no project");
    expect(await remap(t, STAGING)).toMatchObject({ matched: 0, remapped: 0, native: 1, total: 1 });
  });
});

// BUG-7b (walkthrough 2026-11-17): Whagons `files.getFileUrls` resolves each id
// with `getMetadata` then `generateDownloadUrl`. Rust never looks at the object
// when it mints a URL (storage.rs:219-243), so a missing blob is per item: the
// URL is minted and the download answers 404. Only a missing row throws, and
// Rust throws it too (storage.rs:659). See
// docs/cloudflare/verification/BUG-7b-getFileUrls-triage.md.
describe("a batch with a missing blob (BUG-7b)", () => {
  /** whagons5-client gonvex/files.ts `getFileUrls` / `resolveStorageURL`, per id, in order. */
  const getFileUrls = async (t: ReturnType<typeof tenant>, who: FilesSession, ids: string[]) => {
    const result: Record<string, string | null> = {};
    for (const id of ids) {
      const metadata = await t.as(who).call("getMetadata", { fileId: id }) as { tenantId: string; visibility: string };
      result[id] = metadata.tenantId === who.tenantId && metadata.visibility === "tenant"
        ? await t.as(who).call("generateDownloadUrl", { fileId: id, ttlMs: 10 * 60 * 1000 }) as string
        : null;
    }
    return result;
  };

  it("mints a URL for every file of the batch, present or not, as Rust; the missing blob downloads 404", async () => {
    const t = tenant();
    const present = await uploaded(t, t.alice, { visibility: "tenant" });
    const gone = await uploaded(t, t.alice, { visibility: "tenant" });
    await env.FILES.delete(objectKey("proj", t.id, gone));
    // A copied pending row whose bytes never arrived: finalize HEADs a 404 and leaves it pending (storage.rs:660-674).
    const never = (await t.as(t.alice).call("generateUploadUrl", { visibility: "tenant", size: 1, contentType: "image/png" }) as Upload).fileId;

    const urls = await getFileUrls(t, t.bob, [gone, present, never]);
    expect(Object.keys(urls)).toEqual([gone, present, never]);
    for (const url of Object.values(urls)) expect(url).toMatch(new RegExp(`^https://gonvex\\.test/storage/proj/${t.id}/[0-9a-f]{32}\\?exp=\\d+&sig=[0-9a-f]{64}$`));
    expect(await t.as(t.bob).call("getUrl", { fileId: gone })).toEqual(expect.stringContaining(`/storage/proj/${t.id}/${gone}?`));
    expect(await t.rows("SELECT status FROM _gonvex_files WHERE id = ?", never)).toEqual([{ status: "pending" }]);

    const ok = await SELF.fetch(urls[present]!);
    expect(ok.status).toBe(200);
    expect(new Uint8Array(await ok.arrayBuffer())).toEqual(PNG);
    for (const id of [gone, never]) {
      const missing = await SELF.fetch(urls[id]!);
      expect(missing.status).toBe(404);
      expect(await missing.text()).toBe("object not found");
    }
  });

  it("fails the call on a row that is not this tenant's, with Rust's text (storage.rs:649-659: WHERE id AND tenant_id)", async () => {
    const t = tenant();
    const present = await uploaded(t, t.alice, { visibility: "tenant" });
    // A P03 copy keeps the source tenant id in `_gonvex_files` while the object is named devcopy-*.
    const copied = "c".repeat(32);
    await t.rows(
      "INSERT INTO _gonvex_files (id,tenant_id,owner_id,bucket,object_key,visibility,status) VALUES (?,?,?,?,?,'tenant','uploaded')",
      copied, "tenant_source", "mem-alice", config.bucket, `proj/tenant_source/${copied}`,
    );
    expect(await t.as(t.alice).fails("getMetadata", { fileId: copied })).toBe("file not found");
    await expect(getFileUrls(t, t.alice, [present, copied])).rejects.toThrow("file not found");
  });
});

describe("metadata and finalize", () => {
  it("finalizes a proxy upload immediately with its actual size and Rust's JSON", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { visibility: "tenant", size: 8, contentType: "audio/mpeg" }) as Upload;
    const pending = await t.as(t.alice).call("getMetadata", { fileId: target.fileId }) as Record<string, unknown>;
    expect(pending).toEqual({
      id: target.fileId, tenantId: t.id, ownerId: "acct-alice", bucket: "gonvex-cf-dev-files-test",
      objectKey: `proj/${t.id}/${target.fileId}`, contentType: "audio/mpeg", size: 8,
      visibility: "tenant", status: "pending", createdAt: expect.stringMatching(/Z$/),
    });
    expect((await post(target.url, bytes("hello"), "audio/mpeg")).status).toBe(200);
    await t.as(t.alice).call("generateDownloadUrl", { fileId: target.fileId });
    expect(await t.rows("SELECT status,size_bytes FROM _gonvex_files")).toEqual([{ status: "uploaded", size_bytes: 5 }]);
    const done = await t.as(t.alice).call("getMetadata", { fileId: target.fileId }) as Record<string, unknown>;
    expect(done).toMatchObject({ status: "uploaded", size: 5, contentType: "audio/mpeg", checksum: "5d41402abc4b2a76b9719d911017c592" });
    expect(Object.keys(done)).toEqual(["id", "tenantId", "ownerId", "bucket", "objectKey", "contentType", "size", "checksum", "visibility", "status", "createdAt", "uploadedAt"]);
  });

  it("exposes an immediately finalized proxy upload inside a Reducer's transaction", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { visibility: "tenant", size: 3, contentType: "image/webp" }) as Upload;
    expect((await post(target.url, bytes("abc"), "image/webp")).status).toBe(200);
    const report = await t.reducerMetadata(t.bob, target.fileId);
    expect(report.ok).toBe(true);
    expect(JSON.parse(report.ok ? report.value as string : "{}")).toMatchObject({ status: "uploaded", size: 3, contentType: "image/webp" });
    expect(report.committed).toBe(true);
    expect(await t.rows("SELECT status, size_bytes FROM _gonvex_files")).toEqual([{ status: "uploaded", size_bytes: 3 }]);
    const missing = await t.reducerMetadata(t.alice, "nope");
    expect(missing.error?.message).toContain("file not found");
  });

  it("formats times as chrono does", () => {
    expect(rfc3339(1792324800000)).toBe("2026-10-18T12:00:00Z");
    expect(rfc3339(1792324800120)).toBe("2026-10-18T12:00:00.120Z");
  });
});

describe("store (R26: 32 MiB)", () => {
  it("stores bytes as an uploaded file with a SHA-256 checksum", async () => {
    const t = tenant();
    const content = btoa("hello world");
    const stored = await t.as(t.alice).call("store", { contentBase64: content, contentType: "text/plain", visibility: "tenant" }) as Record<string, unknown>;
    expect(stored).toMatchObject({
      status: "uploaded", size: 11, contentType: "text/plain", visibility: "tenant", ownerId: "acct-alice",
      checksum: "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
    });
    expect("uploadedAt" in stored).toBe(true);
    const object = await env.FILES.get(stored["objectKey"] as string);
    expect(await object!.text()).toBe("hello world");
  });

  it("refuses invalid base64 and content over 32 MiB with a clear error", async () => {
    const t = tenant();
    for (const content of ["not base64", "AAA", "AB==", "AA==\n", " AAAA"]) {
      expect(await t.as(t.alice).fails("store", { contentBase64: content })).toBe("storage content is not valid base64");
    }
    const over = "A".repeat((Math.floor(MAX_STORE_BYTES / 3) + 2) * 4);
    expect(await t.as(t.alice).fails("store", { contentBase64: over })).toBe(`storage content exceeds the ${MAX_STORE_BYTES} byte limit`);
    expect(decodeStoreContent("A".repeat(8), 6)).toHaveLength(6);
    expect(() => decodeStoreContent("A".repeat(12), 6)).toThrow("storage content exceeds the 6 byte limit");
    expect(await t.rows("SELECT count(*) AS n FROM _gonvex_files")).toEqual([{ n: 0 }]);
  });
});

describe("direct presigned upload over the Worker body limit (S4)", () => {
  it("returns a presigned R2 PUT bound to If-None-Match and the declared size", async () => {
    const t = tenant();
    const target = await t.as(t.alice).call("generateUploadUrl", { size: 120_000_000, contentType: "video/mp4", visibility: "tenant", expiresMs: 3_600_000 }) as Upload;
    expect(target.method).toBe("PUT");
    expect(target.headers).toEqual({ "Content-Type": "video/mp4", "If-None-Match": "*" });
    const url = new URL(target.url);
    expect(url.host).toBe("k13-test-account.r2.cloudflarestorage.com");
    expect(url.pathname).toBe(`/gonvex-cf-dev-files-test/proj/${t.id}/${target.fileId}`);
    expect(url.searchParams.get("X-Amz-SignedHeaders")).toBe("content-length;content-type;host;if-none-match");
    expect(url.searchParams.get("X-Amz-Expires")).toBe("3600");
    expect(url.searchParams.get("X-Amz-Credential")).toMatch(/^AKIAIOSFODNN7EXAMPLE\/\d{8}\/auto\/s3\/aws4_request$/);
    expect([...url.searchParams.keys()]).toEqual(["X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Date", "X-Amz-Expires", "X-Amz-Signature", "X-Amz-SignedHeaders"]);
    // No proxy ticket for it; the row is pending until a read finalizes it.
    expect(await t.rows("SELECT count(*) AS n FROM _gonvex_storage_uploads")).toEqual([{ n: 0 }]);
    expect(await t.rows("SELECT status, size_bytes FROM _gonvex_files")).toEqual([{ status: "pending", size_bytes: 120_000_000 }]);
  });

  it("signs exactly as SigV4 (the AWS documentation's presigned GET example)", async () => {
    const url = await presignUrl(
      { region: "us-east-1", accessKeyId: "AKIAIOSFODNN7EXAMPLE", secretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY" },
      "GET", new URL("https://examplebucket.s3.amazonaws.com/test.txt"), 86400, new Date("2013-05-24T00:00:00Z"),
    );
    expect(new URL(url).searchParams.get("X-Amz-Signature")).toBe("aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");
  });
});

describe("payloads, keys and signatures", () => {
  it("parses the payload as serde does, before matching the operation", async () => {
    const t = tenant();
    const fails = t.as(t.alice).fails;
    expect(await fails("getMetadata", { fileId: "x", extra: 1 })).toBe("invalid storage payload: unknown field `extra`, expected one of `fileId`, `ttlMs`, `contentBase64`, `contentType`, `size`, `visibility`, `ownerId`, `expiresMs`");
    expect(await fails("generateDownloadUrl", { fileId: "x", ttlMs: "soon" })).toBe('invalid storage payload: invalid type: string "soon", expected i64');
    expect(await fails("generateDownloadUrl", { fileId: "x", ttlMs: 1.5 })).toBe("invalid storage payload: invalid type: floating point `1.5`, expected i64");
    expect(await fails("getMetadata", { fileId: 7 })).toBe("invalid storage payload: invalid type: integer `7`, expected a string");
    expect(await fails("getMetadata", { fileId: null })).toBe("invalid storage payload: invalid type: null, expected a string");
    expect(await fails("getMetadata", "x")).toBe('invalid storage payload: invalid type: string "x", expected struct StorageRequest');
    expect(await fails("rename", { nope: 1 })).toBe("invalid storage payload: unknown field `nope`, expected one of `fileId`, `ttlMs`, `contentBase64`, `contentType`, `size`, `visibility`, `ownerId`, `expiresMs`");
    expect(await fails("rename", {})).toBe('unknown storage operation "rename"');
    expect(await fails("getMetadata", {})).toBe("fileId is required");
    expect(await fails("getUrl", { fileId: "missing" })).toBe("file not found");
    expect(await fails("generateUploadUrl", { contentType: "text/plain" })).toBe("upload size must be a positive integer");
    expect(await fails("generateUploadUrl", { size: 1 })).toBe("upload content type is required");
  });

  it("encodes keys as Rust does", () => {
    expect(encodeKey("project/a b/file")).toBe("project/a%20b/file");
    expect(safeSegment("../tenant one")).toBe("tenant_one");
    expect(safeSegment(" é-x.y_ ")).toBe("-x.y");
    expect(objectKey("p!", "t", "f")).toBe("p/t/f");
  });

  it("scopes signatures by method and, for private files, by owner", async () => {
    const download = await proxySignature("secret", "p/t/f", 100, { kind: "download" });
    const upload = await proxySignature("secret", "p/t/f", 100, { kind: "upload" });
    const mine = await proxySignature("secret", "p/t/f", 100, { kind: "private", ownerId: "a" });
    expect(new Set([download, upload, mine, await proxySignature("secret", "p/t/f", 100, { kind: "private", ownerId: "b" })]).size).toBe(4);
    // Rust's message and key domain: hex(HMAC-SHA256("gonvex-storage:secret", "p/t/f\n100")).
    const key = await crypto.subtle.importKey("raw", new TextEncoder().encode("gonvex-storage:secret"), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    const expected = Array.from(new Uint8Array(await crypto.subtle.sign("HMAC", key, new TextEncoder().encode("p/t/f\n100"))), (b) => b.toString(16).padStart(2, "0")).join("");
    expect(download).toBe(expected);
  });

  it("fails every call with Rust's text when storage is not configured", async () => {
    const actions = new ActionFiles({ tenant: env.TENANT.getByName("unconfigured") as unknown as FilesTenantRpc, bucket: env.FILES, config: undefined });
    await expect(actions.call(person("a", "unconfigured"), "getMetadata", { fileId: "x" })).rejects.toThrow("storage is not configured");
  });
});

describe("rows read and written (PR numbers)", () => {
  it("measures each operation", async () => {
    const t = tenant();
    const measure = async (label: string, run: () => Promise<unknown>) => {
      const before = await t.within((instance) => ({ ...instance.files.stats }));
      await run();
      const after = await t.within((instance) => ({ ...instance.files.stats }));
      return [label, after.statements - before.statements, after.rowsRead - before.rowsRead, after.rowsWritten - before.rowsWritten] as const;
    };
    const target = await t.as(t.alice).call("generateUploadUrl", { visibility: "tenant", size: PNG.byteLength, contentType: "image/png" }) as Upload;
    const table = [
      await measure("generateUploadUrl", () => t.as(t.alice).call("generateUploadUrl", { visibility: "tenant", size: 1, contentType: "application/octet-stream" })),
      await measure("proxy upload (claim)", () => post(target.url, PNG, "image/png")),
      await measure("getMetadata (finalize)", () => t.as(t.alice).call("getMetadata", { fileId: target.fileId })),
      await measure("getUrl", () => t.as(t.alice).call("getUrl", { fileId: target.fileId })),
      await measure("proxy download (lookup)", async () => (await SELF.fetch(await t.as(t.alice).call("getUrl", { fileId: target.fileId }) as string)).arrayBuffer()),
      await measure("store", () => t.as(t.alice).call("store", { contentBase64: "AAAA" })),
      await measure("delete", () => t.as(t.alice).call("delete", { fileId: target.fileId })),
    ];
    // [operation, statements, rows read, rows written] on the tenant object. Writes count index entries.
    expect(table).toEqual([
      ["generateUploadUrl", 2, 0, 6],
      ["proxy upload (claim)", 4, 11, 2],
      ["getMetadata (finalize)", 1, 1, 0],
      ["getUrl", 1, 1, 0],
      ["proxy download (lookup)", 2, 3, 0], // getUrl's row, then the proxy's file + ticket lookup
      ["store", 1, 1, 4],
      ["delete", 2, 2, 1],
    ]);
  });
});

describe("multi-region storage routing and _gonvex_files.bucket compatibility", () => {
  it("routes proxy upload/download through resolve() and honors recorded _gonvex_files.bucket on reads", async () => {
    const t = tenant();
    const fileId = await uploaded(t, t.alice, { visibility: "tenant" });
    const url = await t.as(t.alice).call("getUrl", { fileId }) as string;
    const key = objectKey("proj", t.id, fileId);
    const seenBuckets: string[] = [];
    const fallbackBucket = {
      get: async () => { throw new Error("should not read fallback bucket when bucketFor matches"); },
    } as unknown as R2Bucket;

    const response = await handleStorageRequest(new Request(url), {
      bucket: undefined,
      config,
      tenant: () => { throw new Error("should use resolve()"); },
      resolve: async (project, tenantId) => {
        expect(project).toBe("proj");
        expect(tenantId).toBe(t.id);
        return {
          tenant: t.rpc,
          bucket: fallbackBucket,
          bucketFor: (bucketName) => {
            seenBuckets.push(bucketName);
            return bucketName === config.bucket ? env.FILES : fallbackBucket;
          },
        };
      },
    });
    expect(response.status).toBe(200);
    expect(new Uint8Array(await response.arrayBuffer())).toEqual(PNG);
    expect(seenBuckets).toEqual([config.bucket]);

    // Unknown tenant fails closed (404 on download) without hitting any bucket
    const unknown = await handleStorageRequest(new Request(url), {
      bucket: undefined,
      config,
      tenant: () => { throw new Error("should not call default tenant()"); },
      resolve: async () => null,
    });
    expect(unknown.status).toBe(404);
    expect(await env.FILES.head(key)).not.toBeNull();
  });
});
