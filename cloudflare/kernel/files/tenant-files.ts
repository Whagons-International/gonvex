// The tenant object's side of files (RT/storage.rs StorageManager): the
// `_gonvex_files` rows, the single-use upload tickets (0012 R6), URL minting
// and the owner checks of IB1. R2 calls run here only where Rust's do (finalize
// HEAD, delete); upload and download bytes stream through the router, never
// through the tenant object.
import { FILE_NOT_FOUND, type FilesSession, mayAccess, ownerFor, visibilityFor } from "./access";
import { DEFAULT_DOWNLOAD_SECONDS, DEFAULT_UPLOAD_SECONDS, type FilesConfig, MAX_STORE_BYTES, MAX_UPLOAD_BYTES, ttlSeconds } from "./config";
import { newFileId, objectKey, parseObjectKey } from "./keys";
import { parseStorageRequest, type StorageRequest } from "./request";
import { FILE_COLUMNS, FILES_SCHEMA, type FileMetadata, type FileRow, metadataOf, NOW_MS_SQL, UPLOAD_TICKET_MIGRATIONS, visibilityOf } from "./schema";
import { proxyUrl, type SignatureScope } from "./signing";
import { objectUrl, presignUrl } from "./sigv4";
import { decodeStoreContent, sha256Hex } from "./store";

export const NOT_CONFIGURED = "storage is not configured";
export const UPLOAD_CONSUMED = "upload already consumed";
export const UPLOAD_RESERVATION_UNAVAILABLE = "upload reservation unavailable";
export const UPLOAD_COMPLETION_REJECTED = "upload completion rejected";
export const UPLOAD_CONTENT_TYPE_MISMATCH = "upload content type does not match reservation";
export const UPLOAD_TOO_LARGE = "upload too large";

/** What a stored object adds to `_gonvex_files` (the bytes are already in R2). */
export interface StoredObject {
  fileId: string;
  size: number;
  checksum: string;
  contentType: string;
  visibility: string;
  ownerId: string;
}

/** `POST /dev/internal/files/remap-tenant` (dev only, contract-changes/0091). */
export interface FilesRemapResult {
  fromTenantId: string;
  tenantId: string;
  projectId: string;
  bucket: string;
  dryRun: boolean;
  /** Rows under `fromTenantId` before the call. */
  matched: number;
  /** Rows rewritten by this call (0 on a dry run or a repeat). */
  remapped: number;
  /** Rows still under `fromTenantId` after the call. */
  remaining: number;
  /** Rows under the tenant's own id, with the native key and this bucket. */
  native: number;
  /** Rows under any third tenant id (left alone). */
  otherTenants: number;
  total: number;
}

export type ClaimResult = {
  ok: true;
  consumedAt: number;
  reservedSize: number;
  maxSize: number;
  contentType: string;
} | { ok: false; error: string };

interface UploadReservation {
  object_key: string;
  reserved_size_bytes: number | null;
  content_type: string | null;
  claimed_size_bytes: number | null;
  consumed_at: number | null;
}

interface DownloadTargetRow {
  visibility: string;
  owner_id: string;
  bucket: string;
  deleted_at: number | null;
  status: string;
  size_bytes: number;
  content_type: string;
  upload_key: string | null;
  reserved_size_bytes: number | null;
  upload_content_type: string | null;
  claimed_size_bytes: number | null;
  consumed_at: number | null;
}

/** What the download proxy needs to verify a URL: the row's visibility, owner, and recorded bucket (no row: deleted or unknown). */
export interface DownloadTarget {
  visibility: string;
  ownerId: string;
  bucket?: string;
}

/** What a reader (sandbox `importFile`) gets after the owner check: the metadata and the object key. */
export interface ReadTarget {
  metadata: FileMetadata;
  objectKey: string;
}

export interface TenantFilesOptions {
  sql: SqlStorage;
  /** `ctx.storage.transactionSync`: groups the statements of one step. */
  transactionSync: <T>(closure: () => T) => T;
  bucket: R2Bucket | undefined;
  /** Optional resolver for a row's recorded `_gonvex_files.bucket` (multi-region backward compatibility). */
  bucketFor?: (bucketName: string) => R2Bucket | undefined;
  /** `undefined`: storage is not configured, and every call fails with Rust's text. */
  config: FilesConfig | undefined;
  /** Wall clock in ms (tests pin it). */
  now?: () => number;
}

/** Statement counters, for the rows-read/written numbers each PR states. */
export interface FilesStats {
  statements: number;
  rowsRead: number;
  rowsWritten: number;
}

/** A tenant object's files. One per object; `ensureSchema` once per object instance. */
export class TenantFiles {
  readonly stats: FilesStats = { statements: 0, rowsRead: 0, rowsWritten: 0 };
  private schemaReady = false;
  private readonly now: () => number;

  constructor(private readonly options: TenantFilesOptions) {
    this.now = options.now ?? (() => Date.now());
  }

  get configured(): boolean { return this.options.config !== undefined && this.options.bucket !== undefined; }

  private get config(): FilesConfig {
    if (!this.options.config) throw new Error(NOT_CONFIGURED);
    return this.options.config;
  }

  private get bucket(): R2Bucket {
    if (!this.options.bucket) throw new Error(NOT_CONFIGURED);
    return this.options.bucket;
  }

  /** Resolves the R2 bucket for an existing row's recorded `_gonvex_files.bucket`. */
  private bucketFor(bucketName: string): R2Bucket {
    if (this.options.bucketFor && bucketName && bucketName !== this.options.config?.bucket) {
      const resolved = this.options.bucketFor(bucketName);
      if (!resolved) throw new Error(NOT_CONFIGURED);
      return resolved;
    }
    return this.bucket;
  }

  private exec<T extends Record<string, SqlStorageValue>>(sql: string, ...binds: SqlStorageValue[]): T[] {
    const cursor = this.options.sql.exec<T>(sql, ...binds);
    const rows = cursor.toArray();
    this.stats.statements++;
    this.stats.rowsRead += cursor.rowsRead;
    this.stats.rowsWritten += cursor.rowsWritten;
    return rows;
  }

  /**
   * Creates `_gonvex_files` and the ticket table if absent. Rust runs this DDL
   * on every storage call (`ensure_table`); the kernel runs it once per object
   * instance (E.d.1 "provision once"). The tenant object calls it from its
   * constructor so a Reducer's `getMetadata` never runs DDL inside its own
   * transaction.
   */
  ensureSchema(): void {
    if (this.schemaReady) return;
    this.options.transactionSync(() => {
      for (const statement of FILES_SCHEMA) this.exec(statement);
      const columns = new Set(this.exec<{ name: string }>("PRAGMA table_info(_gonvex_storage_uploads)").map(({ name }) => name));
      for (const [name, statement] of UPLOAD_TICKET_MIGRATIONS) {
        if (!columns.has(name)) this.exec(statement);
      }
    });
    this.schemaReady = true;
  }

  // ---- ctx.storage.call (Actions) ------------------------------------------------

  /** `StorageManager::call`: the payload is parsed before the operation is matched, as in Rust. */
  async call(session: FilesSession, operation: string, payload: unknown): Promise<unknown> {
    if (!this.configured) throw new Error(NOT_CONFIGURED);
    const request = parseStorageRequest(payload);
    this.ensureSchema();
    switch (operation.trim()) {
      case "generateUploadUrl": return this.generateUploadUrl(session, request);
      case "getUrl": return this.downloadUrl(session, request.fileId, true, 0);
      case "generateDownloadUrl": return this.downloadUrl(session, request.fileId, false, request.ttlMs);
      case "getMetadata": return metadataOf(await this.metadata(session, request.fileId, true));
      case "delete": return this.delete(session, request.fileId);
      case "store": {
        const bytes = decodeStoreContent(request.contentBase64);
        const fileId = newFileId();
        const key = objectKey(session.projectId, session.tenantId, fileId);
        const stored = this.prepareStore(session, request, fileId, bytes.byteLength, await sha256Hex(bytes));
        await this.bucket.put(key, bytes, request.contentType ? { httpMetadata: { contentType: request.contentType } } : {});
        return this.recordStored(session, stored);
      }
      default: throw new Error(`unknown storage operation ${JSON.stringify(operation.trim())}`);
    }
  }

  /** The row a `store` will insert, after the owner rule; callers put the bytes only once this passes. */
  prepareStore(session: FilesSession, request: Pick<StorageRequest, "contentType" | "visibility" | "ownerId">, fileId: string, size: number, checksum: string): StoredObject {
    if (!this.configured) throw new Error(NOT_CONFIGURED);
    return {
      fileId,
      size,
      checksum,
      contentType: request.contentType,
      visibility: visibilityFor(session, visibilityOf(request.visibility)),
      ownerId: ownerFor(session, request.ownerId),
    };
  }

  /** Inserts the `uploaded` row of a stored object (storage.rs:296-317). The owner rule is checked again here. */
  recordStored(session: FilesSession, stored: StoredObject): FileMetadata {
    if (!this.configured) throw new Error(NOT_CONFIGURED);
    this.ensureSchema();
    const owner = ownerFor(session, stored.ownerId);
    const visibility = visibilityFor(session, visibilityOf(stored.visibility));
    const key = objectKey(session.projectId, session.tenantId, stored.fileId);
    const [row] = this.exec<FileRow & Record<string, SqlStorageValue>>(
      `INSERT INTO _gonvex_files (id,tenant_id,owner_id,bucket,object_key,content_type,size_bytes,checksum,visibility,status,uploaded_at)
       VALUES (?,?,?,?,?,?,?,?,?,'uploaded',${NOW_MS_SQL}) RETURNING ${FILE_COLUMNS}`,
      stored.fileId, session.tenantId, owner, this.config.bucket, key, stored.contentType, stored.size, stored.checksum, visibility,
    );
    return metadataOf(row!);
  }

  private async generateUploadUrl(session: FilesSession, request: StorageRequest): Promise<unknown> {
    if (request.size > MAX_UPLOAD_BYTES) throw new Error("upload too large");
    if (request.size <= 0) throw new Error("upload size must be a positive integer");
    const contentType = request.contentType.trim();
    const config = this.config;
    const direct = request.size > config.proxyMaxBytes;
    if (!direct && !contentType) throw new Error("upload content type is required");
    if (direct && !config.direct) throw new Error(`uploads over ${config.proxyMaxBytes} bytes need a direct upload URL, which is not configured`);
    const fileId = newFileId();
    const key = objectKey(session.projectId, session.tenantId, fileId);
    const visibility = visibilityFor(session, visibilityOf(request.visibility));
    const owner = ownerFor(session, request.ownerId);
    const seconds = ttlSeconds(request.expiresMs, DEFAULT_UPLOAD_SECONDS);
    this.options.transactionSync(() => {
      this.exec(
        "INSERT INTO _gonvex_files (id,tenant_id,owner_id,bucket,object_key,content_type,size_bytes,visibility,status) VALUES (?,?,?,?,?,?,?,?,'pending')",
        fileId, session.tenantId, owner, config.bucket, key, contentType, request.size, visibility,
      );
      // Every proxy upload URL is ticketed (E.d.3: presign mode is no longer an unticketed bearer URL).
      if (!direct) {
        this.exec(
          "INSERT INTO _gonvex_storage_uploads (object_key,project_id,file_id,reserved_size_bytes,content_type) VALUES (?,?,?,?,?)",
          key, session.projectId, fileId, request.size, contentType,
        );
      }
    });
    const headers: Record<string, string> = {};
    if (contentType) headers["Content-Type"] = contentType;
    if (direct) {
      // Over the Worker body limit: a presigned R2 PUT. Single use comes from a signed `If-None-Match: *`
      // (R2 refuses a second PUT to the key), and the signed Content-Length binds the declared size.
      const signed: Record<string, string> = { "if-none-match": "*", "content-length": String(request.size) };
      if (contentType) signed["content-type"] = contentType;
      const url = await presignUrl(config.direct!, "PUT", objectUrl(config.direct!, key), seconds, new Date(this.now()), signed);
      headers["If-None-Match"] = "*";
      return { fileId, url, method: "PUT", headers };
    }
    const url = await proxyUrl(config.publicUrl, config.secret, key, this.nowSeconds() + seconds, { kind: "upload" });
    return { fileId, url, method: "POST", headers };
  }

  private nowSeconds(): number { return Math.floor(this.now() / 1000); }

  /** `getUrl` (finalize, 10 min) and `generateDownloadUrl` (no finalize, `ttlMs`). IB1: the owner check comes first. */
  private async downloadUrl(session: FilesSession, fileId: string, finalize: boolean, ttlMs: number): Promise<string> {
    const row = await this.metadata(session, fileId, finalize);
    const config = this.config;
    const scope: SignatureScope = row.visibility === "private" ? { kind: "private", ownerId: row.owner_id } : { kind: "download" };
    return proxyUrl(config.publicUrl, config.secret, row.object_key, this.nowSeconds() + ttlSeconds(ttlMs, DEFAULT_DOWNLOAD_SECONDS), scope);
  }

  /** `delete` (storage.rs:249-270): owner check, then the object (missing is fine), then the row. */
  private async delete(session: FilesSession, fileId: string): Promise<null> {
    const row = await this.metadata(session, fileId, false);
    await this.bucketFor(row.bucket).delete(row.object_key);
    this.exec("DELETE FROM _gonvex_files WHERE id=? AND tenant_id=?", fileId, session.tenantId);
    return null;
  }

  private row(fileId: string, tenantId: string): FileRow | undefined {
    return this.exec<FileRow & Record<string, SqlStorageValue>>(`SELECT ${FILE_COLUMNS} FROM _gonvex_files WHERE id=? AND tenant_id=?`, fileId, tenantId)[0];
  }

  /**
   * `metadata` (storage.rs:604-683) with IB1: an unknown file, a deleted one
   * and a private file of someone else all read "file not found". Finalize
   * does the R2 HEAD first and the update after it (no I/O in a transaction).
   */
  async metadata(session: FilesSession, fileId: string, finalize: boolean): Promise<FileRow> {
    if (!fileId.trim()) throw new Error("fileId is required");
    let row = this.row(fileId, session.tenantId);
    if (!row || row.deleted_at !== null || !mayAccess(row, session)) throw new Error(FILE_NOT_FOUND);
    if (finalize && row.status === "pending") {
      const targetBucket = this.bucketFor(row.bucket);
      const head = await targetBucket.head(row.object_key);
      if (head) {
        const reservation = this.uploadReservation(row.object_key);
        if (reservation && !this.validProxyObject(reservation, head.size, head.httpMetadata?.contentType ?? "")) {
          // A proxy object that does not match the durable claim can never be
          // finalized. Remove the immutable orphan before reporting failure.
          await targetBucket.delete(row.object_key);
          throw new Error("file is not uploaded");
        }
        row = this.finalize(fileId, head, reservation !== undefined) ?? row;
      }
    }
    return row;
  }

  /** The finalize UPDATE (storage.rs:657-670); `undefined` if another call finalized it first. */
  private finalize(fileId: string, head: R2Object, proxy: boolean): FileRow | undefined {
    const proxyGuard = proxy
      ? `AND EXISTS (
           SELECT 1 FROM _gonvex_storage_uploads u
           WHERE u.object_key=_gonvex_files.object_key AND u.consumed_at IS NOT NULL
             AND u.reserved_size_bytes IS NOT NULL AND u.reserved_size_bytes>0 AND u.reserved_size_bytes<=?
             AND u.claimed_size_bytes IS NOT NULL AND u.claimed_size_bytes>=0
             AND u.content_type=? AND u.content_type<>''
             AND u.reserved_size_bytes>=? AND u.claimed_size_bytes>=?
         )`
      : "";
    const binds: SqlStorageValue[] = [head.size, head.httpMetadata?.contentType ?? "", head.etag.replace(/^"|"$/g, ""), fileId];
    if (proxy) binds.push(MAX_UPLOAD_BYTES, head.httpMetadata?.contentType ?? "", head.size, head.size);
    return this.exec<FileRow & Record<string, SqlStorageValue>>(
      `UPDATE _gonvex_files SET status='uploaded',size_bytes=?,content_type=COALESCE(NULLIF(?,''),content_type),checksum=?,uploaded_at=${NOW_MS_SQL}
       WHERE id=? AND status='pending' ${proxyGuard} RETURNING ${FILE_COLUMNS}`,
      ...binds,
    )[0];
  }

  /** Sandbox `importFile` (`read_file`, storage.rs:324-363): finalize, owner check, `uploaded` required. */
  async readTarget(session: FilesSession, fileId: string): Promise<ReadTarget> {
    if (!this.configured) throw new Error(NOT_CONFIGURED);
    this.ensureSchema();
    const row = await this.metadata(session, fileId, true);
    if (row.status !== "uploaded") throw new Error("file is not uploaded");
    return { metadata: metadataOf(row), objectKey: row.object_key };
  }

  // ---- dev tooling: P03 copies (contract-changes/0091) --------------------------------

  /**
   * DEV ONLY (the caller enforces the gate). Rewrites the `_gonvex_files` rows a
   * P03 copy carried over with the source tenant's id. Each row gets this
   * tenant's id, the key a native upload would get (`objectKey(project, tenant, id)`)
   * and this deployment's bucket. Its upload ticket follows the key. One
   * transaction. Idempotent: a second run matches no row.
   */
  remapTenant(input: { fromTenantId: string; tenantId: string; projectId: string; dryRun: boolean }): FilesRemapResult {
    const from = input.fromTenantId.trim();
    const to = input.tenantId;
    if (!from) throw new Error("fromTenantId is required");
    if (from === to) throw new Error("fromTenantId must differ from the tenant's own id");
    if (!input.projectId) throw new Error("tenant has no project");
    const bucket = this.config.bucket;
    this.ensureSchema();
    const prefix = objectKey(input.projectId, to, "");
    return this.options.transactionSync((): FilesRemapResult => {
      const ids = this.exec<{ id: string }>("SELECT id FROM _gonvex_files WHERE tenant_id=? ORDER BY id", from).map((row) => row.id);
      if (!input.dryRun) {
        for (const id of ids) {
          const key = prefix + id;
          this.exec("UPDATE _gonvex_files SET tenant_id=?,object_key=?,bucket=? WHERE id=? AND tenant_id=?", to, key, bucket, id, from);
          this.exec("UPDATE _gonvex_storage_uploads SET object_key=?,project_id=? WHERE file_id=?", key, input.projectId, id);
        }
      }
      const count = (sql: string, ...binds: SqlStorageValue[]) => Number(this.exec<{ n: number }>(sql, ...binds)[0]?.n ?? 0);
      return {
        fromTenantId: from,
        tenantId: to,
        projectId: input.projectId,
        bucket,
        dryRun: input.dryRun,
        matched: ids.length,
        remapped: input.dryRun ? 0 : ids.length,
        remaining: count("SELECT count(*) AS n FROM _gonvex_files WHERE tenant_id=?", from),
        native: count("SELECT count(*) AS n FROM _gonvex_files WHERE tenant_id=? AND bucket=? AND object_key=?||id", to, bucket, prefix),
        otherTenants: count("SELECT count(*) AS n FROM _gonvex_files WHERE tenant_id NOT IN (?,?)", from, to),
        total: count("SELECT count(*) AS n FROM _gonvex_files"),
      };
    });
  }

  // ---- the /storage proxy -------------------------------------------------------------

  /**
   * Claims a single-use upload ticket (storage.rs proxy_put, 382-449): refused
   * when consumed, or when the file row is no longer `pending`. A key with no
   * ticket is refused too: the kernel mints no unticketed proxy upload URL.
   */
  claimUpload(key: string, contentType: string, declaredSize: number | undefined): ClaimResult {
    if (!this.configured) return { ok: false, error: NOT_CONFIGURED };
    this.ensureSchema();
    return this.options.transactionSync((): ClaimResult => {
      const ticket = this.exec<{
        project_id: string;
        file_id: string;
        reserved_size_bytes: number | null;
        content_type: string | null;
        claimed_size_bytes: number | null;
        consumed_at: number | null;
      }>(
        "SELECT project_id,file_id,reserved_size_bytes,content_type,claimed_size_bytes,consumed_at FROM _gonvex_storage_uploads WHERE object_key=?", key,
      )[0];
      if (!ticket || ticket.consumed_at !== null) return { ok: false, error: UPLOAD_CONSUMED };
      const reservedSize = ticket.reserved_size_bytes;
      if (reservedSize === null || ticket.content_type === null || !Number.isSafeInteger(reservedSize)
          || reservedSize <= 0 || reservedSize > MAX_UPLOAD_BYTES || !ticket.content_type) {
        return { ok: false, error: UPLOAD_RESERVATION_UNAVAILABLE };
      }
      const file = this.exec<{ status: string; size_bytes: number; content_type: string }>(
        "SELECT status,size_bytes,content_type FROM _gonvex_files WHERE id=? AND object_key=? AND deleted_at IS NULL",
        ticket.file_id, key,
      )[0];
      if (file?.status !== "pending") return { ok: false, error: UPLOAD_CONSUMED };
      if (Number(file.size_bytes) !== reservedSize || file.content_type !== ticket.content_type) {
        return { ok: false, error: UPLOAD_RESERVATION_UNAVAILABLE };
      }
      // Request validation and consumption are one transaction. A refusal
      // never needs a compensating release RPC and therefore cannot strand a
      // ticket when that RPC is unavailable.
      if (contentType !== ticket.content_type) return { ok: false, error: UPLOAD_CONTENT_TYPE_MISMATCH };
      if (declaredSize !== undefined && (!Number.isSafeInteger(declaredSize) || declaredSize < 0
          || declaredSize > MAX_UPLOAD_BYTES || declaredSize > reservedSize)) {
        return { ok: false, error: UPLOAD_TOO_LARGE };
      }
      const maxSize = declaredSize ?? Math.min(reservedSize, MAX_STORE_BYTES);
      const claimed = this.exec<{ consumed_at: number }>(
        `UPDATE _gonvex_storage_uploads SET consumed_at=${NOW_MS_SQL},claimed_size_bytes=?
         WHERE object_key=? AND consumed_at IS NULL RETURNING consumed_at`, maxSize, key,
      )[0];
      return claimed
        ? { ok: true, consumedAt: claimed.consumed_at, reservedSize, maxSize, contentType: ticket.content_type }
        : { ok: false, error: UPLOAD_CONSUMED };
    });
  }

  /** A failed PUT releases its claim (storage.rs:452-468). */
  releaseUpload(key: string, consumedAt: number): void {
    this.ensureSchema();
    this.exec("UPDATE _gonvex_storage_uploads SET consumed_at=NULL,claimed_size_bytes=NULL WHERE object_key=? AND consumed_at=?", key, consumedAt);
  }

  /** Finalizes a successful proxy upload with the actual bytes written, releasing any unused reservation. */
  completeUpload(key: string, consumedAt: number, actualSize: number, actualContentType: string, checksum: string): void {
    this.ensureSchema();
    if (!Number.isSafeInteger(actualSize) || actualSize < 0 || actualSize > MAX_UPLOAD_BYTES) {
      throw new Error(UPLOAD_COMPLETION_REJECTED);
    }
    const completed = this.exec<{ id: string }>(
      `UPDATE _gonvex_files
       SET status='uploaded',size_bytes=?,
           content_type=(SELECT content_type FROM _gonvex_storage_uploads WHERE object_key=? AND consumed_at=?),
           checksum=?,uploaded_at=${NOW_MS_SQL}
       WHERE object_key=? AND deleted_at IS NULL AND status IN ('pending','uploaded')
         AND EXISTS (
           SELECT 1 FROM _gonvex_storage_uploads
           WHERE object_key=? AND consumed_at=? AND reserved_size_bytes IS NOT NULL
             AND reserved_size_bytes>0 AND reserved_size_bytes<=?
             AND claimed_size_bytes IS NOT NULL AND claimed_size_bytes>=0
             AND content_type=? AND content_type<>''
             AND reserved_size_bytes>=? AND claimed_size_bytes>=?
         )
       RETURNING id`,
      actualSize, key, consumedAt, checksum, key, key, consumedAt, MAX_UPLOAD_BYTES, actualContentType, actualSize, actualSize,
    )[0];
    if (!completed) throw new Error(UPLOAD_COMPLETION_REJECTED);
  }

  /**
   * 0012 R13: the download proxy's row lookup. `null` for an unknown or
   * deleted file. Read-only, so a lookup on a key no tenant owns writes nothing.
   */
  downloadTarget(key: string): DownloadTarget | null {
    const parsed = parseObjectKey(key);
    if (!parsed) return null;
    let row: DownloadTargetRow | undefined;
    try {
      row = this.exec<DownloadTargetRow & Record<string, SqlStorageValue>>(
        `SELECT f.visibility,f.owner_id,f.bucket,f.deleted_at,f.status,f.size_bytes,f.content_type,
                u.object_key AS upload_key,u.reserved_size_bytes,u.content_type AS upload_content_type,
                u.claimed_size_bytes,u.consumed_at
         FROM _gonvex_files f LEFT JOIN _gonvex_storage_uploads u ON u.object_key=f.object_key
         WHERE f.id=? AND f.object_key=?`, parsed.fileId, key,
      )[0];
    } catch (error) {
      if (String((error as Error)?.message).includes("no such table")) return null;
      throw error;
    }
    if (!row || row.deleted_at !== null) return null;
    if (row.upload_key !== null) {
      const reservation: UploadReservation = {
        object_key: row.upload_key,
        reserved_size_bytes: row.reserved_size_bytes,
        content_type: row.upload_content_type,
        claimed_size_bytes: row.claimed_size_bytes,
        consumed_at: row.consumed_at,
      };
      if (row.status !== "uploaded") return null;
      if (!this.usedBeforeReservations(reservation) && !this.validProxyObject(reservation, Number(row.size_bytes), row.content_type)) return null;
    }
    return { visibility: row.visibility, ownerId: row.owner_id, ...(row.bucket ? { bucket: row.bucket } : {}) };
  }

  private uploadReservation(key: string): UploadReservation | undefined {
    return this.exec<UploadReservation & Record<string, SqlStorageValue>>(
      "SELECT object_key,reserved_size_bytes,content_type,claimed_size_bytes,consumed_at FROM _gonvex_storage_uploads WHERE object_key=?",
      key,
    )[0];
  }

  /**
   * A consumed ticket from before UPLOAD_TICKET_MIGRATIONS: all three added
   * columns are NULL, so there is no reservation to compare the object with.
   * No current ticket looks like this: minting always records a size and a type,
   * and claiming requires them. Only the download of an `uploaded` file
   * accepts it; claim, completion and finalize still refuse it.
   */
  private usedBeforeReservations(ticket: UploadReservation): boolean {
    return ticket.consumed_at !== null && ticket.reserved_size_bytes === null
      && ticket.content_type === null && ticket.claimed_size_bytes === null;
  }

  private validProxyObject(ticket: UploadReservation, size: number, contentType: string): boolean {
    const reserved = ticket.reserved_size_bytes;
    const claimed = ticket.claimed_size_bytes;
    return ticket.consumed_at !== null
      && Number.isSafeInteger(reserved) && reserved! > 0 && reserved! <= MAX_UPLOAD_BYTES
      && Number.isSafeInteger(claimed) && claimed! >= 0
      && Number.isSafeInteger(size) && size >= 0 && size <= reserved! && size <= claimed!
      && typeof ticket.content_type === "string" && ticket.content_type.length > 0
      && contentType === ticket.content_type;
  }
}
