// X17d + DOD #2: binary-packed SnapshotCache byte accounting, round-trip fidelity, and LRU eviction across owners.
import { describe, expect, it } from "vitest";
import { Aggregate, hashesDigest } from "../canonical.ts";
import {
  ROW_OVERHEAD_BYTES,
  SnapshotCache,
  decodeAllRowsJson,
  decodeInlineHashesJson,
  decodePageSlice,
  decodeRowHash,
  decodeRowKey,
  decodeRowText,
  packSnapshotRows,
  retainedRowBytes,
  wholeSetDigestOf,
  type CachedSnapshot,
} from "../snapshot-cache.ts";

function makeEntry(rows: number, text = `{"id":"k","body":"${"x".repeat(100)}"}`, paged = true): CachedSnapshot {
  const list = Array.from({ length: rows }, (_, i) => ({
    key: `k${i}`,
    text,
    hash: `${i.toString(16).padStart(8, "0")}${"a".repeat(56)}`,
  }));
  const packed = packSnapshotRows(list, {
    paged,
    maxPageBodyBytes: 240 * 1024,
    pageRows: 512,
    inlineHashLimit: 2048,
  });
  return {
    epoch: "e",
    revision: 1,
    fingerprint: "f",
    schema: 0,
    packed: packed.packed,
    aggregate: packed.aggregate,
    wholeSetDigest: packed.wholeSetDigest,
    inlineHashesBytes: packed.inlineHashesBytes,
    pageSlices: packed.pageSlices,
    maxPageBodyBytes: packed.maxPageBodyBytes,
    window: { rows, bytes: 0, truncated: false } as never,
    bytes: packed.bytes,
  };
}

describe("X17d + DOD #2 binary snapshot cache accounting", () => {
  it("counts UTF-16 text, key and hash plus per-row overhead in legacy estimator and shrinks memory with binary packing", () => {
    const sample = [{ key: "ab", text: "héllo", hash: "0".repeat(64) }];
    expect(retainedRowBytes(sample)).toBe(2 * (5 + 2 + 64) + ROW_OVERHEAD_BYTES);

    const many = Array.from({ length: 500 }, (_, i) => ({
      key: `item-${String(i).padStart(4, "0")}`,
      text: `{"id":"item-${String(i).padStart(4, "0")}","label":"${"x".repeat(160)}"}`,
      hash: `${i.toString(16).padStart(8, "0")}${"f".repeat(56)}`,
    }));
    const legacyBytes = retainedRowBytes(many);
    const packed = packSnapshotRows(many, { paged: true, maxPageBodyBytes: 240 * 1024, pageRows: 512, inlineHashLimit: 2048 });
    // UTF-8 + 32-byte raw hashes + zero per-row JS objects must be > 2.5x smaller than UTF-16 row objects.
    expect(packed.bytes * 2.5).toBeLessThan(legacyBytes);
  });

  it("round-trips packed UTF-8 rows, keys, hashes, page slices, inline hashes, and reversible digests bit-for-bit", () => {
    const rows = Array.from({ length: 12 }, (_, i) => ({
      key: `k-${i}`,
      text: `{"id":"k-${i}","txt":"héllo-${i}"}`,
      hash: `${(i + 1).toString(16).padStart(8, "0")}${"b".repeat(56)}`,
    }));
    const packed = packSnapshotRows(rows, { paged: false, inlineHashLimit: 2048 });
    const entry: CachedSnapshot = {
      epoch: "e", revision: 1, fingerprint: "f", schema: 0,
      packed: packed.packed, aggregate: packed.aggregate, wholeSetDigest: packed.wholeSetDigest,
      inlineHashesBytes: packed.inlineHashesBytes, pageSlices: packed.pageSlices,
      maxPageBodyBytes: packed.maxPageBodyBytes, window: { rows: rows.length, bytes: 0, truncated: false } as never,
      bytes: packed.bytes,
    };

    expect(decodeAllRowsJson(entry.packed)).toBe(rows.map((r) => r.text).join(","));
    for (let i = 0; i < rows.length; i++) {
      expect(decodeRowKey(entry.packed, i)).toBe(rows[i]!.key);
      expect(decodeRowText(entry.packed, i)).toBe(rows[i]!.text);
      expect(decodeRowHash(entry.packed, i)).toBe(rows[i]!.hash);
    }

    const expectedXor = new Aggregate("xor1");
    const expectedSum = new Aggregate("sum128-v1");
    const hashMap = new Map<string, string>();
    for (const r of rows) {
      expectedXor.add(r.hash);
      expectedSum.add(r.hash);
      hashMap.set(r.key, r.hash);
    }
    const restoredXor = new Aggregate("xor1");
    restoredXor.restore(entry.aggregate);
    const restoredSum = new Aggregate("sum128-v1");
    restoredSum.restore(entry.aggregate);
    expect(restoredXor.digest()).toBe(expectedXor.digest());
    expect(restoredSum.digest()).toBe(expectedSum.digest());
    expect(wholeSetDigestOf(entry)).toBe(hashesDigest(hashMap));
    expect(decodeInlineHashesJson(entry)).toContain(`"k-0":"${rows[0]!.hash}"`);

    // Paged slices decode contiguously with zero re-joining.
    const paged = packSnapshotRows(rows, { paged: true, maxPageBodyBytes: 120, pageRows: 5 });
    expect(paged.pageSlices!.length).toBeGreaterThan(2);
    const reconstructed = paged.pageSlices!.map((s) => decodePageSlice(paged.packed, s)).join(",");
    expect(reconstructed).toBe(rows.map((r) => r.text).join(","));
  });

  it("evicts least recently used entries across owners and frees them", () => {
    const one = makeEntry(100), budget = one.bytes * 4 + 10;
    const cache = new SnapshotCache(budget);
    const a = {}, b = {};
    cache.set(a, "x", one);
    cache.set(b, "y", makeEntry(100));
    cache.set(a, "z", makeEntry(100));
    expect(cache.bytes).toBe(3 * one.bytes);
    cache.get(a, "x"); // x is now more recent than y
    cache.set(b, "w", makeEntry(100));
    cache.set(b, "v", makeEntry(100)); // over budget: the least recently used (y, owned by b) leaves
    expect(cache.get(b, "y")).toBeUndefined();
    expect(cache.get(a, "x")).toBeDefined();
    expect(cache.bytes).toBeLessThanOrEqual(budget);
  });

  it("does not store an entry over a quarter of the budget", () => {
    const cache = new SnapshotCache(1000);
    cache.set({}, "big", makeEntry(10));
    expect(cache.bytes).toBe(0);
  });
});
