// The /storage/{*key} routes (RT/lib.rs:560-566, 653-885) on the router Worker.
//
//   GET  (and HEAD)  signed download: row lookup in the tenant object (0012 R13), then an R2 range GET, streamed
//   POST, PUT        signed single-use upload: ticket claim in the tenant object, then an R2 conditional PUT
//   OPTIONS          preflight: 204 with a valid upload signature, else 403
//
// Bytes never pass through the tenant object. Status codes, bodies and headers
// are Rust's; the differences are IB1's (README.md).
import type { FilesConfig } from "../../kernel/files/config";
import { parseObjectKey } from "../../kernel/files/keys";
import { protectStorageResponse, storageCors } from "../../kernel/files/media";
import type { FilesTenantRpc } from "../../kernel/files/rpc";
import { type SignatureScope, verifyProxy } from "../../kernel/files/signing";
import { UPLOAD_CONSUMED, UPLOAD_CONTENT_TYPE_MISMATCH, UPLOAD_RESERVATION_UNAVAILABLE, UPLOAD_TOO_LARGE } from "../../kernel/files/tenant-files";

export const STORAGE_PREFIX = "/storage/";

export interface StorageRouteOptions {
  bucket: R2Bucket | undefined;
  config: FilesConfig | undefined;
  /** The tenant object for a tenant id (`idFromName(tenantId)`). */
  tenant: (tenantId: string) => FilesTenantRpc;
  /** Optional multi-region per-tenant resolver returning the tenant stub, regional bucket, and per-row bucket resolver. */
  resolve?: (project: string, tenantId: string) => Promise<{
    tenant: FilesTenantRpc;
    bucket: R2Bucket | undefined;
    bucketFor?: (bucketName: string) => R2Bucket | undefined;
  } | null>;
  /** Optional resolver for an existing row's recorded `_gonvex_files.bucket`. */
  bucketFor?: (bucketName: string, fallback: R2Bucket | undefined) => R2Bucket | undefined;
  /** Unix seconds (tests pin it). */
  nowSeconds?: () => number;
}

const INVALID_SIGNATURE = "invalid or expired storage signature";

function text(status: number, body: string, cors = true): Response {
  const response = new Response(body, { status, headers: { "content-type": "text/plain; charset=utf-8" } });
  if (cors) storageCors(response.headers);
  return response;
}

function json(status: number, body: unknown): Response {
  const response = Response.json(body, { status });
  storageCors(response.headers);
  return response;
}

interface ProxyQuery {
  exp: number;
  sig: string;
  upload: number | undefined;
}

/** Rust's integer `FromStr` errors, as serde_urlencoded reports them. */
function parseInteger(value: string, min: bigint, max: bigint): number | string {
  if (value === "") return "cannot parse integer from empty string";
  const body = value[0] === "+" || (value[0] === "-" && min < 0n) ? value.slice(1) : value;
  if (body === "" || !/^[0-9]+$/.test(body)) return "invalid digit found in string";
  const parsed = BigInt(value[0] === "+" ? body : value);
  if (parsed > max) return "number too large to fit in target type";
  if (parsed < min) return "number too small to fit in target type";
  return Number(parsed);
}

/**
 * `Query<StorageProxyQuery>` (`exp: i64`, `sig: String`, `upload: Option<u8>`):
 * axum answers a bad query with 400 "Failed to deserialize query string: …",
 * before the handler, so without the storage CORS headers.
 */
function parseQuery(url: URL): ProxyQuery | Response {
  const seen = new Map<string, string>();
  for (const [name, value] of url.searchParams) {
    if (name !== "exp" && name !== "sig" && name !== "upload") continue;
    if (seen.has(name)) return text(400, `Failed to deserialize query string: duplicate field \`${name}\``, false);
    seen.set(name, value);
  }
  const fail = (message: string) => text(400, `Failed to deserialize query string: ${message}`, false);
  let exp: number | undefined;
  let upload: number | undefined;
  for (const [name, value] of seen) {
    if (name === "exp") {
      const parsed = parseInteger(value, -(2n ** 63n), 2n ** 63n - 1n);
      if (typeof parsed === "string") return fail(`exp: ${parsed}`);
      exp = parsed;
    } else if (name === "upload") {
      const parsed = parseInteger(value, 0n, 255n);
      if (typeof parsed === "string") return fail(`upload: ${parsed}`);
      upload = parsed;
    }
  }
  if (exp === undefined) return fail("missing field `exp`");
  if (!seen.has("sig")) return fail("missing field `sig`");
  return { exp, sig: seen.get("sig")!, upload };
}

/** axum's `Path<String>` percent-decodes the wildcard. */
function keyOf(url: URL): string | undefined {
  try {
    return decodeURIComponent(url.pathname.slice(STORAGE_PREFIX.length));
  } catch {
    return undefined;
  }
}

export async function handleStorageRequest(request: Request, options: StorageRouteOptions): Promise<Response> {
  const url = new URL(request.url);
  const key = keyOf(url);
  if (key === undefined) return text(400, "Invalid URL: Cannot parse percent-encoded path", false);
  const method = request.method.toUpperCase();
  if (method !== "GET" && method !== "HEAD" && method !== "POST" && method !== "PUT" && method !== "OPTIONS") {
    return new Response(null, { status: 405, headers: { allow: "GET,HEAD,POST,PUT,OPTIONS" } });
  }
  const query = parseQuery(url);
  if (query instanceof Response) return query;
  const now = options.nowSeconds?.() ?? Math.floor(Date.now() / 1000);
  if (!options.config || (!options.bucket && !options.resolve)) {
    // Rust signs with an empty secret when storage is unconfigured and then fails at S3; nothing verifies here.
    return text(403, INVALID_SIGNATURE);
  }
  const config = options.config;
  if (method === "OPTIONS") {
    const valid = query.upload === 1 && await verifyProxy(config.secret, key, query.exp, query.sig, { kind: "upload" }, now);
    if (!valid) return text(403, INVALID_SIGNATURE);
    const response = new Response(null, { status: 204 });
    storageCors(response.headers);
    return response;
  }
  if (method === "POST" || method === "PUT") return upload(request, key, query, now, options.bucket, config, options);
  return download(request, key, query, now, options.bucket, config, options, method === "HEAD");
}

async function download(request: Request, key: string, query: ProxyQuery, now: number, defaultBucket: R2Bucket | undefined, config: FilesConfig, options: StorageRouteOptions, head: boolean): Promise<Response> {
  if (query.upload !== undefined || query.exp <= now || query.sig.length === 0) return text(403, INVALID_SIGNATURE);
  const parsed = parseObjectKey(key);
  let target = null;
  let bucket = defaultBucket;
  let rowBucketFor: ((bucketName: string) => R2Bucket | undefined) | undefined;
  try {
    if (parsed && options.resolve) {
      const resolved = await options.resolve(parsed.project, parsed.tenant);
      if (resolved) {
        bucket = resolved.bucket;
        rowBucketFor = resolved.bucketFor;
        target = await resolved.tenant.filesDownloadTarget(key);
      }
    } else if (parsed) {
      target = await options.tenant(parsed.tenant).filesDownloadTarget(key);
    }
  } catch (error) {
    return text(502, String((error as Error)?.message ?? error));
  }
  // IB1 / R13: a private file opens only with a URL minted for its owner.
  const scope: SignatureScope = target?.visibility === "private" ? { kind: "private", ownerId: target.ownerId } : { kind: "download" };
  if (!await verifyProxy(config.secret, key, query.exp, query.sig, scope, now)) return text(403, INVALID_SIGNATURE);
  // A deleted file: Rust's S3 GET is a 404 for it.
  if (!target) return text(404, "object not found");
  const readBucket = target.bucket
    ? (rowBucketFor ? rowBucketFor(target.bucket) : options.bucketFor ? options.bucketFor(target.bucket, bucket) : bucket)
    : bucket;
  if (!readBucket) return text(502, "storage is not configured");
  const range = request.headers.get("range");
  let object: R2ObjectBody | R2Object | null;
  try {
    const ranged = Boolean(range && range.trim());
    object = head && !ranged ? await readBucket.head(key) : await readBucket.get(key, ranged ? { range: request.headers } : {});
  } catch (error) {
    // An unsatisfiable range: S3 answers 416, which Rust does not forward (lib.rs:717).
    if (/range/i.test(String((error as Error)?.message))) return text(404, "object not found");
    return text(502, String((error as Error)?.message ?? error));
  }
  if (!object || (!head && !("body" in object))) return text(404, "object not found");
  const headers = new Headers();
  let status = 200;
  let length = object.size;
  const partial = object.range as { offset?: number; length?: number; suffix?: number } | undefined;
  if (range && range.trim() && partial) {
    const offset = partial.suffix !== undefined ? Math.max(object.size - partial.suffix, 0) : partial.offset ?? 0;
    length = partial.suffix !== undefined ? object.size - offset : partial.length ?? object.size - offset;
    status = 206;
    headers.set("content-range", `bytes ${offset}-${offset + length - 1}/${object.size}`);
  }
  headers.set("accept-ranges", "bytes");
  headers.set("content-length", String(length));
  if (object.httpMetadata?.contentType) headers.set("content-type", object.httpMetadata.contentType);
  headers.set("etag", object.httpEtag);
  headers.set("last-modified", object.uploaded.toUTCString());
  protectStorageResponse(headers);
  headers.set("cache-control", "private, max-age=300");
  storageCors(headers);
  if (head) {
    if ("body" in object) await (object as R2ObjectBody).body.cancel();
    return new Response(null, { status, headers });
  }
  return new Response((object as R2ObjectBody).body, { status, headers });
}

async function upload(request: Request, key: string, query: ProxyQuery, now: number, defaultBucket: R2Bucket | undefined, config: FilesConfig, options: StorageRouteOptions): Promise<Response> {
  if (query.upload !== 1 || !await verifyProxy(config.secret, key, query.exp, query.sig, { kind: "upload" }, now)) return text(403, INVALID_SIGNATURE);
  const declared = request.headers.get("content-length");
  const length = declared !== null && /^\d+$/.test(declared) ? Number(declared) : undefined;
  const parsed = parseObjectKey(key);
  if (!parsed) return json(409, { error: UPLOAD_CONSUMED });
  let tenant: FilesTenantRpc;
  let bucket = defaultBucket;
  if (options.resolve) {
    let resolved: { tenant: FilesTenantRpc; bucket: R2Bucket | undefined } | null;
    try {
      resolved = await options.resolve(parsed.project, parsed.tenant);
    } catch (error) {
      return json(502, { error: String((error as Error)?.message ?? error) });
    }
    if (!resolved) return json(409, { error: UPLOAD_CONSUMED });
    tenant = resolved.tenant;
    bucket = resolved.bucket;
  } else {
    tenant = options.tenant(parsed.tenant);
  }
  if (!bucket) return json(502, { error: "storage is not configured" });
  const contentType = request.headers.get("content-type") ?? "";
  let claim;
  try {
    claim = await tenant.filesClaimUpload(key, contentType, length);
  } catch (error) {
    return json(502, { error: String((error as Error)?.message ?? error) });
  }
  if (!claim.ok) {
    if (claim.error === UPLOAD_CONTENT_TYPE_MISMATCH) return json(400, { error: claim.error });
    if (claim.error === UPLOAD_TOO_LARGE) return text(413, UPLOAD_TOO_LARGE);
    const conflict = claim.error === UPLOAD_CONSUMED || claim.error === UPLOAD_RESERVATION_UNAVAILABLE;
    return json(conflict ? 409 : 502, { error: claim.error });
  }
  const release = () => tenant.filesReleaseUpload(key, claim.consumedAt).catch(() => undefined);
  // Unknown-length bodies are buffered before R2 sees a byte. The ticket is
  // the actual limit; 32 MiB remains only the isolate-safety outer bound.
  let body: ReadableStream | ArrayBuffer | null = request.body;
  let bodyOverflowed = false;
  if (length === undefined) {
    let buffered: ArrayBuffer | undefined;
    try {
      buffered = await readCapped(request.body, claim.maxSize);
    } catch (error) {
      await release();
      return json(502, { error: String((error as Error)?.message ?? error) });
    }
    if (!buffered) {
      await release();
      return text(413, "upload too large");
    }
    body = buffered;
  } else {
    // Content-Length is attacker-controlled. Keep the streaming path for
    // large proxy uploads, but error the source before R2 can atomically
    // commit a byte beyond the smaller declared/reserved claim.
    body = cappedStream(request.body, claim.maxSize, () => { bodyOverflowed = true; });
  }
  let failure: string | undefined;
  let stored: R2Object | null = null;
  try {
    // `If-None-Match: *` at the store, atomically with the write (storage.rs put_once).
    stored = await bucket.put(key, body, {
      onlyIf: new Headers({ "if-none-match": "*" }),
      httpMetadata: { contentType: claim.contentType },
    });
    if (!stored) failure = UPLOAD_CONSUMED;
  } catch (error) {
    failure = String((error as Error)?.message ?? error);
  }
  if (failure !== undefined) {
    await release();
    if (bodyOverflowed || failure.includes(UPLOAD_TOO_LARGE)) return text(413, UPLOAD_TOO_LARGE);
    return json(failure === UPLOAD_CONSUMED ? 409 : 502, { error: failure });
  }
  // Defense in depth for alternate R2 implementations: successful storage
  // must report a size inside the durable claim before metadata can advance.
  if (stored!.size > claim.maxSize || stored!.size > claim.reservedSize) {
    await bucket.delete(key);
    await release();
    return text(413, UPLOAD_TOO_LARGE);
  }
  try {
    await tenant.filesCompleteUpload(
      key, claim.consumedAt, stored!.size, stored!.httpMetadata?.contentType ?? "", stored!.etag.replace(/^"|"$/g, ""),
    );
  } catch (error) {
    // The immutable object exists and the ticket stays consumed. A later
    // metadata read can still finalize it by HEAD, as before this RPC existed.
    return json(502, { error: String((error as Error)?.message ?? error) });
  }
  return json(200, { storageId: key.split("/").pop() ?? "" });
}

function cappedStream(body: ReadableStream<Uint8Array> | null, limit: number, overflow: () => void): ReadableStream<Uint8Array> | null {
  if (!body) return null;
  let total = 0;
  const capped = new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, controller) {
      total += chunk.byteLength;
      if (total > limit) {
        overflow();
      }
      controller.enqueue(chunk);
    },
  });
  // R2 accepts only a request body or the readable side of a
  // FixedLengthStream. The counting transform distrusts the request header;
  // the fixed-length stage keeps the resulting stream eligible for R2.
  return body.pipeThrough(capped).pipeThrough(new FixedLengthStream(limit));
}

async function readCapped(body: ReadableStream<Uint8Array> | null, limit: number): Promise<ArrayBuffer | undefined> {
  if (!body) return new ArrayBuffer(0);
  const chunks: Uint8Array[] = [];
  let total = 0;
  const reader = body.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > limit) {
      await reader.cancel();
      return undefined;
    }
    chunks.push(value);
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out.buffer;
}
