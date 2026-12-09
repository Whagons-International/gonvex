/**
 * Class-keyed binary SnapshotCache (X17d + DOD #2):
 *
 * Stores the admitted rows of a cold replica snapshot in compact UTF-8 / raw-hash
 * binary buffers keyed by **resolved visibility class** (`moduleId`, `tenantId`,
 * `path`, `argsText`, `classFingerprint`, `framingMode`) instead of `member.id`,
 * so N members sharing the same visibility class share one cached snapshot with
 * zero extra SQLite scans and zero per-row JS object / UTF-16 bloat.
 *
 * Exactness (subscription.ts decides; this module only stores):
 * - Only plans without `inherits`/`inheritsAny` are cached.
 * - Different visibility class fingerprints NEVER share an entry.
 * - An entry is served only when the open's own visibility class fingerprint matches,
 *   the epoch and schema generation match, history is retained past the entry, and
 *   the change log shows no transaction since then on the collection's table, the
 *   plan's dependency / permission tables, or `members`.
 * - Envelopes (`id`, `snapshotId`, `cursor`, `scope`, `visibilityScope`) are never
 *   cached; hits stamp them cheaply around the pre-encoded UTF-8 page/row slices.
 *
 * Ownership and bounds: entries belong to one engine (its visibility registry: one
 * tenant object's lifetime). The isolate keeps at most `SNAPSHOT_CACHE_MAX_BYTES`,
 * least recently used out first; a collected owner's entries leave the budget when
 * it is finalized. Uses dense integer slot ids in the LRU map (zero string-key
 * concatenation).
 */
import { hashesDigest, type AggregateState } from "./canonical.ts";
import { formatInlineHashesJson } from "./frames.ts";
import type { ScannedRow } from "./scan.ts";
import type { ReplicaWindow } from "./window.ts";

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();
const HEX = "0123456789abcdef";
const MASK128 = (1n << 128n) - 1n;

/**
 * Compact binary row store: all row JSON payloads in one comma-delimited UTF-8
 * buffer (so any contiguous page `[from, to)` is a zero-copy subarray!), all keys
 * in one contiguous UTF-8 buffer, and all SHA-256 hashes as raw 32-byte digests.
 */
export interface PackedRows {
  readonly count: number;
  /** Contiguous UTF-8 bytes: `row0,row1,...,rowN-1`. */
  readonly rowBytes: Uint8Array;
  /** End byte offset of row `i` in `rowBytes`; start is `i === 0 ? 0 : rowEnds[i - 1] + 1`. */
  readonly rowEnds: Uint32Array;
  /** Contiguous UTF-8 bytes of all row keys. */
  readonly keyBytes: Uint8Array;
  /** End byte offset of key `i` in `keyBytes`; start is `i === 0 ? 0 : keyEnds[i - 1]`. */
  readonly keyEnds: Uint32Array;
  /** Raw 32-byte SHA-256 digests (`count * 32` bytes). */
  readonly hashBytes: Uint8Array;
}

/** Pre-computed page boundary slice inside `PackedRows.rowBytes`. */
export interface CachedPageSlice {
  readonly startByte: number;
  readonly endByte: number;
  readonly rowCount: number;
  readonly bodyBytes: number;
}

export interface CachedSnapshot {
  readonly epoch: string;
  readonly revision: number;
  readonly fingerprint: string;
  /** #528 re-review 3: the tenant's schema generation when the entry was checked; any schema change since is a miss. */
  readonly schema: number;
  /** Binary-packed UTF-8 rows, keys, and 32-byte hashes (zero per-row JS objects). */
  readonly packed: PackedRows;
  /** Pre-computed reversible aggregate state (`xor1` + `sum128-v1`) for O(1) restore. */
  readonly aggregate: AggregateState;
  /** Cached legacy `hashesDigest` (computed on store for inline snapshots, or lazily on first `wholeSet` open). */
  wholeSetDigest: string | undefined;
  /** Pre-encoded UTF-8 `"hashes":{...},` fragment for non-paged snapshots under `INLINE_HASH_LIMIT`. */
  readonly inlineHashesBytes: Uint8Array | undefined;
  /** Pre-computed page boundaries into `packed.rowBytes` for `paged: true` opens. */
  readonly pageSlices: readonly CachedPageSlice[] | undefined;
  /** Maximum `bodyBytes` across `pageSlices`, for an O(1) caller-envelope fit check. */
  readonly maxPageBodyBytes: number;
  readonly window: ReplicaWindow;
  readonly bytes: number;
}

export const SNAPSHOT_CACHE_MAX_BYTES = 24 * 1024 * 1024;
/** Legacy V8 per-row overhead constant retained for accounting helper compatibility. */
export const ROW_OVERHEAD_BYTES = 160;
/** Fixed per-entry metadata overhead (entry object, typed array headers, aggregate state). */
export const ENTRY_OVERHEAD_BYTES = 320;

/** Estimated retained bytes of legacy JS row objects (kept for unit test compatibility). */
export function retainedRowBytes(rows: readonly { key: string; text: string; hash: string }[]): number {
  let bytes = 0;
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i]!;
    bytes += 2 * (row.text.length + row.key.length + row.hash.length) + ROW_OVERHEAD_BYTES;
  }
  return bytes;
}

/** Exact retained bytes of a binary-packed snapshot entry. */
export function retainedPackedBytes(
  packed: PackedRows,
  inlineHashesBytes?: Uint8Array,
  pageSlices?: readonly CachedPageSlice[],
): number {
  return packed.rowBytes.byteLength
    + packed.rowEnds.byteLength
    + packed.keyBytes.byteLength
    + packed.keyEnds.byteLength
    + packed.hashBytes.byteLength
    + (inlineHashesBytes ? inlineHashesBytes.byteLength : 0)
    + (pageSlices ? pageSlices.length * 48 : 0)
    + ENTRY_OVERHEAD_BYTES;
}

function hexNibble(code: number): number {
  if (code >= 48 && code <= 57) return code - 48;
  if (code >= 97 && code <= 102) return code - 87;
  if (code >= 65 && code <= 70) return code - 55;
  return -1;
}

/** Parses a 64-char hex hash into `dst` at `offset`. Returns true iff it was strict lowercase `[0-9a-f]{64}`. */
function parseHashHexInto(hash: string, dst: Uint8Array, offset: number): boolean {
  let strictLower = hash.length === 64;
  for (let i = 0; i < 32; i++) {
    const c0 = hash.charCodeAt(i * 2);
    const c1 = hash.charCodeAt(i * 2 + 1);
    if (strictLower && ((c0 < 48 || c0 > 57) && (c0 < 97 || c0 > 102))) strictLower = false;
    if (strictLower && ((c1 < 48 || c1 > 57) && (c1 < 97 || c1 > 102))) strictLower = false;
    const hi = hexNibble(c0);
    const lo = hexNibble(c1);
    dst[offset + i] = hi >= 0 && lo >= 0 ? (hi << 4) | lo : 0;
  }
  return strictLower;
}

/** Decodes raw 32-byte hash at `index` back into a 64-char lowercase hex string. */
export function decodeRowHash(packed: PackedRows, index: number): string {
  const bytes = packed.hashBytes;
  const off = index * 32;
  let out = "";
  for (let i = 0; i < 32; i++) {
    const b = bytes[off + i]!;
    out += HEX[b >> 4]! + HEX[b & 15]!;
  }
  return out;
}

/** Decodes row `index`'s key string from `packed.keyBytes`. */
export function decodeRowKey(packed: PackedRows, index: number): string {
  const start = index === 0 ? 0 : packed.keyEnds[index - 1]!;
  const end = packed.keyEnds[index]!;
  return textDecoder.decode(packed.keyBytes.subarray(start, end));
}

/** Decodes row `index`'s JSON text string from `packed.rowBytes`. */
export function decodeRowText(packed: PackedRows, index: number): string {
  const start = index === 0 ? 0 : packed.rowEnds[index - 1]! + 1;
  const end = packed.rowEnds[index]!;
  return textDecoder.decode(packed.rowBytes.subarray(start, end));
}

/** Decodes one pre-built page slice's comma-delimited rows JSON in a single native decode call. */
export function decodePageSlice(packed: PackedRows, slice: CachedPageSlice): string {
  if (slice.rowCount === 0) return "";
  return textDecoder.decode(packed.rowBytes.subarray(slice.startByte, slice.endByte));
}

/** Decodes the entire comma-delimited rows JSON buffer in a single native decode call. */
export function decodeAllRowsJson(packed: PackedRows): string {
  if (packed.count === 0) return "";
  return textDecoder.decode(packed.rowBytes);
}

/** Decodes pre-encoded `"hashes":{...},` bytes if present. */
export function decodeInlineHashesJson(entry: CachedSnapshot): string {
  return entry.inlineHashesBytes ? textDecoder.decode(entry.inlineHashesBytes) : "";
}

/** Computes (once) and caches the legacy whole-set `hashesDigest` of a cached entry. */
export function wholeSetDigestOf(entry: CachedSnapshot): string {
  if (entry.wholeSetDigest !== undefined) return entry.wholeSetDigest;
  const packed = entry.packed;
  const map = new Map<string, string>();
  for (let i = 0; i < packed.count; i++) {
    map.set(decodeRowKey(packed, i), decodeRowHash(packed, i));
  }
  entry.wholeSetDigest = hashesDigest(map);
  return entry.wholeSetDigest;
}

/**
 * Computes pre-built page slices over `packed.rowEnds` using exact UTF-8 byte lengths
 * already present in `packed.rowBytes`, bounded by `maxBodyBytes` and `pageRows`.
 */
export function buildPageSlices(
  packed: PackedRows,
  maxBodyBytes: number,
  pageRows: number,
): { readonly slices: readonly CachedPageSlice[]; readonly maxPageBodyBytes: number } {
  const count = packed.count;
  if (count === 0) {
    return {
      slices: [{ startByte: 0, endByte: 0, rowCount: 0, bodyBytes: 0 }],
      maxPageBodyBytes: 0,
    };
  }
  const slices: CachedPageSlice[] = [];
  let maxSeen = 0;
  let pageStartRow = 0;
  let pageStartByte = 0;
  let pageEndByte = 0;
  let pageRowCount = 0;
  const ends = packed.rowEnds;
  for (let i = 0; i < count; i++) {
    const rStart = i === 0 ? 0 : ends[i - 1]! + 1;
    const rEnd = ends[i]!;
    const rBytes = rEnd - rStart;
    const nextBody = pageRowCount === 0 ? rBytes : (rEnd - pageStartByte);
    if (pageRowCount > 0 && (nextBody > maxBodyBytes || pageRowCount >= pageRows)) {
      const bodyBytes = pageEndByte - pageStartByte;
      if (bodyBytes > maxSeen) maxSeen = bodyBytes;
      slices.push({ startByte: pageStartByte, endByte: pageEndByte, rowCount: pageRowCount, bodyBytes });
      pageStartRow = i;
      pageStartByte = rStart;
      pageEndByte = rEnd;
      pageRowCount = 1;
    } else {
      if (pageRowCount === 0) {
        pageStartRow = i;
        pageStartByte = rStart;
      }
      pageEndByte = rEnd;
      pageRowCount += 1;
    }
  }
  // Emit final page (including any remaining rows from pageStartRow..count-1).
  if (pageRowCount > 0 || slices.length === 0) {
    void pageStartRow;
    const bodyBytes = pageEndByte - pageStartByte;
    if (bodyBytes > maxSeen) maxSeen = bodyBytes;
    slices.push({ startByte: pageStartByte, endByte: pageEndByte, rowCount: pageRowCount, bodyBytes });
  }
  return { slices, maxPageBodyBytes: maxSeen };
}

export interface PackSnapshotOptions {
  /** Whether to pre-build page slices (`paged: true`). */
  readonly paged: boolean;
  /** Maximum body bytes per page when `paged` is true (`PAGE_BYTES - reserveBytes`). */
  readonly maxPageBodyBytes?: number;
  /** Maximum rows per page when `paged` is true (`PAGE_ROWS`). */
  readonly pageRows?: number;
  /** Inline hash limit for non-paged snapshots (`INLINE_HASH_LIMIT`). */
  readonly inlineHashLimit?: number;
}

/**
 * Packs scanned rows into a compact binary `PackedRows` representation, computes
 * both `xor1` and `sum128-v1` aggregate digests in one pass, and optionally builds
 * pre-sliced page boundaries or inline hashes bytes.
 */
export function packSnapshotRows(
  rows: readonly Pick<ScannedRow, "key" | "text" | "hash">[],
  options: PackSnapshotOptions,
): {
  readonly packed: PackedRows;
  readonly aggregate: AggregateState;
  readonly wholeSetDigest: string | undefined;
  readonly inlineHashesBytes: Uint8Array | undefined;
  readonly pageSlices: readonly CachedPageSlice[] | undefined;
  readonly maxPageBodyBytes: number;
  readonly bytes: number;
} {
  const count = rows.length;
  const encodedRows: Uint8Array[] = new Array(count);
  const encodedKeys: Uint8Array[] = new Array(count);
  let totalRowBytes = count > 1 ? count - 1 : 0; // commas between rows
  let totalKeyBytes = 0;

  for (let i = 0; i < count; i++) {
    const row = rows[i]!;
    const rb = textEncoder.encode(row.text);
    const kb = textEncoder.encode(row.key);
    encodedRows[i] = rb;
    encodedKeys[i] = kb;
    totalRowBytes += rb.byteLength;
    totalKeyBytes += kb.byteLength;
  }

  const rowBytes = new Uint8Array(totalRowBytes);
  const rowEnds = new Uint32Array(count);
  const keyBytes = new Uint8Array(totalKeyBytes);
  const keyEnds = new Uint32Array(count);
  const hashBytes = new Uint8Array(count * 32);

  const xor = new Uint8Array(32);
  let sum = 0n;
  let validSumRows = 0;
  const hashView = new DataView(hashBytes.buffer, hashBytes.byteOffset, hashBytes.byteLength);

  let rowPos = 0;
  let keyPos = 0;
  for (let i = 0; i < count; i++) {
    if (i > 0) rowBytes[rowPos++] = 44; // ','
    const rb = encodedRows[i]!;
    rowBytes.set(rb, rowPos);
    rowPos += rb.byteLength;
    rowEnds[i] = rowPos;

    const kb = encodedKeys[i]!;
    keyBytes.set(kb, keyPos);
    keyPos += kb.byteLength;
    keyEnds[i] = keyPos;

    const hashOff = i * 32;
    const strict = parseHashHexInto(rows[i]!.hash, hashBytes, hashOff);
    for (let b = 0; b < 32; b++) xor[b] = xor[b]! ^ hashBytes[hashOff + b]!;
    if (strict) {
      const hi = hashView.getBigUint64(hashOff, false);
      const lo = hashView.getBigUint64(hashOff + 8, false);
      sum = (sum + ((hi << 64n) | lo)) & MASK128;
      validSumRows += 1;
    }
  }

  const packed: PackedRows = { count, rowBytes, rowEnds, keyBytes, keyEnds, hashBytes };
  const aggregate: AggregateState = { xor, sum, rows: validSumRows };

  let wholeSetDigest: string | undefined;
  let inlineHashesBytes: Uint8Array | undefined;
  if (!options.paged && options.inlineHashLimit !== undefined && count <= options.inlineHashLimit) {
    const keysArr: string[] = new Array(count);
    const hashesArr: string[] = new Array(count);
    const hashMap = new Map<string, string>();
    for (let i = 0; i < count; i++) {
      const r = rows[i]!;
      keysArr[i] = r.key;
      hashesArr[i] = r.hash;
      hashMap.set(r.key, r.hash);
    }
    wholeSetDigest = hashesDigest(hashMap);
    inlineHashesBytes = textEncoder.encode(formatInlineHashesJson(keysArr, hashesArr));
  }

  let pageSlices: readonly CachedPageSlice[] | undefined;
  let maxPageBodyBytes = 0;
  if (options.paged && options.maxPageBodyBytes !== undefined && options.pageRows !== undefined) {
    const built = buildPageSlices(packed, options.maxPageBodyBytes, options.pageRows);
    pageSlices = built.slices;
    maxPageBodyBytes = built.maxPageBodyBytes;
  }

  const bytes = retainedPackedBytes(packed, inlineHashesBytes, pageSlices);
  return { packed, aggregate, wholeSetDigest, inlineHashesBytes, pageSlices, maxPageBodyBytes, bytes };
}

interface CacheSlot {
  readonly slotId: number;
  readonly ownerId: number;
  readonly key: string;
  readonly entry: CachedSnapshot;
}

export class SnapshotCache {
  private readonly byOwner = new WeakMap<object, { id: number; entries: Map<string, CacheSlot> }>();
  /** Entry maps by owner id (never reference their owner, so an owner can still be collected). */
  private readonly maps = new Map<number, Map<string, CacheSlot>>();
  /** LRU order keyed by dense monotonic integer `slotId` (zero string-key concatenation). */
  private readonly order = new Map<number, CacheSlot>();
  private readonly finalizer = new FinalizationRegistry<number>((id) => this.dropOwner(id));
  private total = 0;
  private nextOwnerId = 0;
  private nextSlotId = 0;
  readonly stats = { hits: 0, misses: 0, stores: 0, evictions: 0 };

  constructor(private readonly maxBytes = SNAPSHOT_CACHE_MAX_BYTES) {}

  get(owner: object, key: string): CachedSnapshot | undefined {
    const record = this.byOwner.get(owner);
    const slot = record?.entries.get(key);
    if (slot) {
      this.order.delete(slot.slotId);
      this.order.set(slot.slotId, slot);
      return slot.entry;
    }
    return undefined;
  }

  set(owner: object, key: string, entry: CachedSnapshot): void {
    if (entry.bytes > this.maxBytes / 4) return;
    let record = this.byOwner.get(owner);
    if (!record) {
      record = { id: ++this.nextOwnerId, entries: new Map() };
      this.byOwner.set(owner, record);
      this.maps.set(record.id, record.entries);
      this.finalizer.register(owner, record.id);
    }
    this.remove(record.entries, key);
    const slot: CacheSlot = { slotId: ++this.nextSlotId, ownerId: record.id, key, entry };
    record.entries.set(key, slot);
    this.order.set(slot.slotId, slot);
    this.total += entry.bytes;
    this.stats.stores++;
    while (this.total > this.maxBytes && this.order.size) {
      const oldest = this.order.values().next().value!;
      this.remove(this.maps.get(oldest.ownerId), oldest.key, oldest);
      this.stats.evictions++;
    }
  }

  delete(owner: object, key: string): void {
    const record = this.byOwner.get(owner);
    if (record) this.remove(record.entries, key);
  }

  get bytes(): number { return this.total; }

  private remove(entries: Map<string, CacheSlot> | undefined, key: string, known?: CacheSlot): void {
    const slot = known ?? entries?.get(key);
    if (!slot) return;
    this.order.delete(slot.slotId);
    entries?.delete(key);
    this.total -= slot.entry.bytes;
  }

  /** A collected owner: its entries are unreachable, so their bytes leave the budget now. */
  private dropOwner(id: number): void {
    const entries = this.maps.get(id);
    if (entries) {
      for (const slot of entries.values()) {
        this.order.delete(slot.slotId);
        this.total -= slot.entry.bytes;
      }
      entries.clear();
      this.maps.delete(id);
    }
  }
}

/** One per isolate: every tenant object of the isolate shares the byte budget. */
export const snapshotCache = new SnapshotCache();
