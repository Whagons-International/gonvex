import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import {
  LOCATION_HINTS,
  allowedRegions,
  assertResidentObject,
  filesBucket,
  filesBucketByName,
  filesBucketName,
  isMultiRegionEnv,
  resident,
  residentEnv,
  residentHandler,
  stackJurisdiction,
  tenantNamespace,
  tenantStub,
  validateLocationHint,
} from "../residency";
import {
  admitPlacement,
  admitRegion,
  installRegionSchema,
  placementOfTenant,
  placementsOf,
  recordPlacement,
  stackRegion,
  tenantRegion,
} from "../../../control/operator/regions";
import { handleTenantTransfer } from "../tenant-transfer";
import { Sql } from "../../../control/src/sql";
import type { ProbeEnv } from "./worker";

interface FakeStubCall {
  method: "get" | "getByName";
  name: string;
  jurisdiction: string | null;
  options: DurableObjectNamespaceGetDurableObjectOptions | undefined;
}

/** A namespace as the platform shapes it: `jurisdiction(j)` returns a namespace whose ids carry `j`. */
function fakeNamespace(
  jurisdiction: string | null = null,
  calls: string[] = [],
  stubCalls: FakeStubCall[] = [],
  { omitGetByName = false } = {},
) {
  const id = (name: string) => ({ name, jurisdiction: jurisdiction ?? undefined, toString: () => `${jurisdiction ?? "none"}:${name}`, equals: () => false });
  const ns: Record<string, unknown> = {
    idFromName: id,
    newUniqueId: () => id("unique"),
    idFromString: (s: string) => id(s),
    get: (i: { name: string }, options?: DurableObjectNamespaceGetDurableObjectOptions) => {
      stubCalls.push({ method: "get", name: i.name, jurisdiction, options });
      return { id: i, name: i.name, options, assemblyTransfer: async () => Response.json({ ok: true, jurisdiction, options: options ?? null }) };
    },
    jurisdiction: (j: string) => { calls.push(j); return fakeNamespace(j, calls, stubCalls, { omitGetByName }); },
  };
  if (!omitGetByName) {
    ns.getByName = (n: string, options?: DurableObjectNamespaceGetDurableObjectOptions) => {
      stubCalls.push({ method: "getByName", name: n, jurisdiction, options });
      return { id: id(n), name: n, options, assemblyTransfer: async () => Response.json({ ok: true, jurisdiction, options: options ?? null }) };
    };
  }
  return ns as {
    idFromName: (n: string) => { name: string; jurisdiction: string | undefined; toString: () => string; equals: () => boolean };
    newUniqueId: () => unknown;
    idFromString: (s: string) => unknown;
    get: (i: { name: string }, options?: DurableObjectNamespaceGetDurableObjectOptions) => { id: { name: string; jurisdiction: string | undefined }; name: string; options?: DurableObjectNamespaceGetDurableObjectOptions };
    getByName: (n: string, options?: DurableObjectNamespaceGetDurableObjectOptions) => { id: { name: string; jurisdiction: string | undefined }; name: string; options?: DurableObjectNamespaceGetDurableObjectOptions };
    jurisdiction: (j: string) => unknown;
  };
}

describe("stack jurisdiction", () => {
  it("is null when unset and refuses unknown values (fail closed)", () => {
    expect(stackJurisdiction({})).toBeNull();
    expect(stackJurisdiction({ GONVEX_JURISDICTION: "" })).toBeNull();
    expect(stackJurisdiction({ GONVEX_JURISDICTION: "eu" })).toBe("eu");
    expect(() => stackJurisdiction({ GONVEX_JURISDICTION: "EU" })).toThrow(/not one of/);
    expect(() => stackJurisdiction({ GONVEX_JURISDICTION: "us" })).toThrow(/not one of/);
  });

  it("restricts every Durable Object namespace once and leaves other bindings alone", () => {
    const calls: string[] = [];
    const service = { fetch: () => new Response(""), idFromName: () => "rpc answers anything", get: () => null, jurisdiction: () => { throw new Error("not a namespace"); } };
    const bucket = { put: () => null };
    const raw = { GONVEX_JURISDICTION: "eu", TENANT: fakeNamespace(null, calls), CONTROL: fakeNamespace(null, calls), ACTIONS: service, FILES: bucket, NAME: "x" };
    const out = residentEnv(raw);
    expect(calls).toEqual(["eu", "eu"]);
    expect(out.TENANT.idFromName("t1").jurisdiction).toBe("eu");
    expect(out.CONTROL.getByName("control").id.jurisdiction).toBe("eu");
    expect(out.ACTIONS).toBe(service);
    expect(out.FILES).toBe(bucket);
    expect(out.NAME).toBe("x");
    expect(residentEnv(raw)).toBe(out);
    expect(residentEnv(out)).toBe(out);
    expect(calls).toHaveLength(2);
    expect(raw.TENANT.idFromName("t1").jurisdiction).toBeUndefined();
  });

  it("is the identity without a jurisdiction", () => {
    expect(residentEnv(env)).toBe(env);
    const plain = { TENANT: fakeNamespace() };
    expect(residentEnv(plain)).toBe(plain);
  });

  it("refuses an object reached outside the stack jurisdiction", () => {
    const stack = { GONVEX_JURISDICTION: "eu" };
    expect(() => assertResidentObject({ id: { jurisdiction: undefined, toString: () => "0123456789abcdef" } }, stack)).toThrow(/outside the stack jurisdiction eu/);
    expect(() => assertResidentObject({ id: { jurisdiction: "fedramp", toString: () => "0123456789abcdef" } }, stack)).toThrow(/outside/);
    expect(() => assertResidentObject({ id: { jurisdiction: "eu", toString: () => "x" } }, stack)).not.toThrow();
    expect(() => assertResidentObject({}, stack)).not.toThrow(); // WorkerEntrypoint: no id
    expect(() => assertResidentObject({ id: { jurisdiction: undefined } }, {})).not.toThrow(); // no stack jurisdiction
  });

  it("wraps classes: the constructor sees the resident env and the class keeps its name", () => {
    // The platform's base classes need a real DurableObjectState; the mixin itself only needs (ctx, env).
    class Base { constructor(readonly ctx: DurableObjectState, readonly env: Record<string, unknown>) {} seen() { return this.env; } }
    const Wrapped = resident(Base);
    expect(Wrapped.name).toBe("Base");
    const calls: string[] = [];
    const ctx = { id: { jurisdiction: "eu", toString: () => "eu-id" } } as unknown as DurableObjectState;
    const object = new Wrapped(ctx, { GONVEX_JURISDICTION: "eu", TENANT: fakeNamespace(null, calls) });
    expect(calls).toEqual(["eu"]);
    expect(((object as Base).seen().TENANT as ReturnType<typeof fakeNamespace>).idFromName("a").jurisdiction).toBe("eu");
    expect(() => new Wrapped({ id: { jurisdiction: undefined, toString: () => "plain-object-id" } } as unknown as DurableObjectState, { GONVEX_JURISDICTION: "eu", TENANT: fakeNamespace() })).toThrow(/outside/);
  });

  it("wraps default handlers", async () => {
    const calls: string[] = [];
    const handler = residentHandler({ fetch: (_r: Request, e: { TENANT: ReturnType<typeof fakeNamespace> }) => Response.json(e.TENANT.idFromName("a").jurisdiction ?? null) });
    const response = await handler.fetch(new Request("http://x/"), { GONVEX_JURISDICTION: "eu", TENANT: fakeNamespace(null, calls) } as never);
    expect(await response.json()).toBe("eu");
  });

  it("an unrestricted stack serves its probes as before", async () => {
    const probe = (env as unknown as ProbeEnv).PROBE.getByName("plain");
    const info = await (probe as unknown as { info(): Promise<{ jurisdiction: string | null; name: string }> }).info();
    expect(info.name).toBe("plain");
    expect(info.jurisdiction).toBeNull();
    const residency = await (probe as unknown as { gonvexResidency(): Promise<{ stackJurisdiction: string | null }> }).gonvexResidency();
    expect(residency.stackJurisdiction).toBeNull();
  });
});

describe("tenant regions in the control catalog", () => {
  it("records the stack's region and refuses one the stack cannot place", () => {
    expect(stackRegion({})).toBeNull();
    expect(stackRegion({ GONVEX_JURISDICTION: "eu" })).toBe("eu");
    expect(() => stackRegion({ GONVEX_JURISDICTION: "moon" })).toThrow();
    expect(admitRegion("eu", undefined)).toEqual({ region: "eu" });
    expect(admitRegion("eu", "eu")).toEqual({ region: "eu" });
    expect(admitRegion(null, undefined)).toEqual({ region: null });
    expect(admitRegion(null, "eu")).toMatchObject({ error: expect.stringMatching(/GONVEX_JURISDICTION=eu/) });
    expect(admitRegion("eu", "fedramp")).toMatchObject({ error: expect.stringMatching(/keeps data in eu/) });
    expect(admitRegion("eu", "mars")).toMatchObject({ error: expect.stringMatching(/region must be one of/) });
    const recorded = new Map([["p\u0000a", "eu"], ["p\u0000b", null]]);
    expect(tenantRegion(recorded, "eu", "p", "a")).toBe("eu");
    expect(tenantRegion(recorded, "eu", "p", "b")).toBeNull();
    expect(tenantRegion(recorded, "eu", "p", "legacy")).toBe("eu");
  });

  it("validates official location hints and jurisdiction compatibility (fail closed)", () => {
    expect(LOCATION_HINTS).toEqual(["wnam", "enam", "sam", "weur", "eeur", "apac", "oc", "afr", "me"]);
    for (const hint of LOCATION_HINTS) {
      expect(validateLocationHint(hint, null)).toEqual({ locationHint: hint });
    }
    expect(validateLocationHint(undefined, "eu")).toEqual({ locationHint: null });
    expect(validateLocationHint("weur", "eu")).toEqual({ locationHint: "weur" });
    expect(validateLocationHint("eeur", "eu")).toEqual({ locationHint: "eeur" });
    expect(validateLocationHint("wnam", "eu")).toMatchObject({ error: expect.stringMatching(/conflicts with region eu/) });
    expect(validateLocationHint("sam", "eu")).toMatchObject({ error: expect.stringMatching(/conflicts with region eu/) });
    expect(validateLocationHint("wnam", "fedramp")).toEqual({ locationHint: "wnam" });
    expect(validateLocationHint("enam", "fedramp")).toEqual({ locationHint: "enam" });
    expect(validateLocationHint("weur", "fedramp")).toMatchObject({ error: expect.stringMatching(/conflicts with region fedramp/) });
    expect(validateLocationHint("mars", null)).toMatchObject({ error: expect.stringMatching(/locationHint must be one of/) });
    expect(validateLocationHint(123, null)).toMatchObject({ error: expect.stringMatching(/locationHint must be one of/) });

    expect(admitPlacement(null, undefined, "sam")).toEqual({ region: null, locationHint: "sam" });
    expect(admitPlacement("eu", undefined, "weur")).toEqual({ region: "eu", locationHint: "weur" });
    expect(admitPlacement("eu", undefined, "wnam")).toMatchObject({ error: expect.stringMatching(/conflicts with region eu/) });
    expect(admitPlacement(null, "eu", "weur", ["default", "eu"])).toEqual({ region: "eu", locationHint: "weur" });
    expect(admitPlacement(null, "eu", "sam", ["default", "eu"])).toMatchObject({ error: expect.stringMatching(/conflicts with region eu/) });
    expect(admitPlacement("eu", "default", "sam", ["default", "eu"])).toEqual({ region: null, locationHint: "sam" });
    expect(admitPlacement(null, "fedramp", undefined, ["default", "eu"])).toMatchObject({ error: expect.stringMatching(/not in this stack's allowed regions/) });
    expect(admitPlacement(null, undefined, undefined, ["eu", "fedramp"])).toMatchObject({ error: expect.stringMatching(/region is required/) });
  });

  it("supports multi-region shared-stack routing, strict assertResidentObject, and regional R2 buckets", () => {
    expect(allowedRegions({})).toBeNull();
    expect(allowedRegions({ GONVEX_ALLOWED_REGIONS: "default,eu" })).toEqual(["default", "eu"]);
    expect(allowedRegions({ GONVEX_JURISDICTION: "eu", GONVEX_ALLOWED_REGIONS: "default, eu" })).toEqual(["default", "eu"]);
    expect(() => allowedRegions({ GONVEX_ALLOWED_REGIONS: "default,mars" })).toThrow(/not one of/);
    expect(() => allowedRegions({ GONVEX_ALLOWED_REGIONS: " , " })).toThrow(/at least one/);
    expect(() => allowedRegions({ GONVEX_JURISDICTION: "eu", GONVEX_ALLOWED_REGIONS: "default,fedramp" })).toThrow(/not included/);

    // Multi-region residentEnv keeps Control/Gateway in home jurisdiction while leaving TENANT/ACTION_HOST dynamic.
    const nsCalls: string[] = [];
    const stubCalls: FakeStubCall[] = [];
    const multiRaw = {
      GONVEX_JURISDICTION: "eu",
      GONVEX_ALLOWED_REGIONS: "default,eu",
      CONTROL: fakeNamespace(null, nsCalls, stubCalls),
      GATEWAY: fakeNamespace(null, nsCalls, stubCalls),
      TENANT: fakeNamespace(null, nsCalls, stubCalls),
      ACTION_HOST: fakeNamespace(null, nsCalls, stubCalls),
    };
    expect(isMultiRegionEnv(multiRaw)).toBe(true);
    const multiRes = residentEnv(multiRaw);
    expect(nsCalls).toEqual(["eu", "eu"]); // only CONTROL and GATEWAY
    expect(multiRes.CONTROL.idFromName("control").jurisdiction).toBe("eu");
    expect(multiRes.TENANT.idFromName("t-default").jurisdiction).toBeUndefined();

    // tenantNamespace & tenantStub on multi-region stack
    expect(tenantNamespace(multiRes as never, "eu").idFromName("t-eu").jurisdiction).toBe("eu");
    expect(tenantNamespace(multiRes as never, null).idFromName("t-default").jurisdiction).toBeUndefined();
    expect(() => tenantNamespace(multiRes as never, "fedramp")).toThrow(/not in GONVEX_ALLOWED_REGIONS/);

    tenantStub(multiRes as never, "t-latam", { region: null, locationHint: "sam" });
    tenantStub(multiRes as never, "t-eu", { region: "eu", locationHint: "weur" });
    tenantStub(multiRes as never, "t-plain");
    expect(stubCalls).toEqual([
      { method: "getByName", name: "t-latam", jurisdiction: null, options: { locationHint: "sam" } },
      { method: "getByName", name: "t-eu", jurisdiction: "eu", options: { locationHint: "weur" } },
      { method: "getByName", name: "t-plain", jurisdiction: null, options: undefined },
    ]);
    expect(() => tenantStub(multiRes as never, "t-bad", { region: "eu", locationHint: "sam" })).toThrow(/conflicts with region eu/);

    // Fallback to namespace.get(idFromName, { locationHint }) when getByName is absent
    const getOnlyCalls: FakeStubCall[] = [];
    const getOnlyEnv = { TENANT: fakeNamespace(null, [], getOnlyCalls, { omitGetByName: true }) };
    tenantStub(getOnlyEnv as never, "t-apac", { locationHint: "apac" });
    expect(getOnlyCalls).toEqual([
      { method: "get", name: "t-apac", jurisdiction: null, options: { locationHint: "apac" } },
    ]);

    // assertResidentObject on multi-region stacks
    const defaultAndEu = { GONVEX_ALLOWED_REGIONS: "default,eu" };
    expect(() => assertResidentObject({ id: { jurisdiction: undefined, toString: () => "plain" } }, defaultAndEu)).not.toThrow();
    expect(() => assertResidentObject({ id: { jurisdiction: "eu", toString: () => "eu-obj" } }, defaultAndEu)).not.toThrow();
    expect(() => assertResidentObject({ id: { jurisdiction: "fedramp", toString: () => "fed-obj" } }, defaultAndEu)).toThrow(/outside the stack allowed regions/);

    const euAndFedramp = { GONVEX_JURISDICTION: "eu", GONVEX_ALLOWED_REGIONS: "eu,fedramp" };
    expect(() => assertResidentObject({ id: { jurisdiction: "eu", toString: () => "eu-obj" } }, euAndFedramp)).not.toThrow();
    expect(() => assertResidentObject({ id: { jurisdiction: "fedramp", toString: () => "fed-obj" } }, euAndFedramp)).not.toThrow();
    expect(() => assertResidentObject({ id: { jurisdiction: undefined, toString: () => "plain" } }, euAndFedramp)).toThrow(/outside the stack allowed regions/);

    // Regional R2 files bucket selection & fail-closed behavior
    const defaultBucket = { name: "default" } as unknown as R2Bucket;
    const euBucket = { name: "eu" } as unknown as R2Bucket;
    const multiFilesEnv = {
      GONVEX_ALLOWED_REGIONS: "default,eu",
      FILES: defaultBucket,
      FILES_EU: euBucket,
      GONVEX_STORAGE_BUCKET: "stack-files",
      GONVEX_STORAGE_BUCKET_EU: "stack-files-eu",
    };
    expect(filesBucket(multiFilesEnv, null)).toBe(defaultBucket);
    expect(filesBucket(multiFilesEnv, "eu")).toBe(euBucket);
    expect(filesBucketName(multiFilesEnv, null)).toBe("stack-files");
    expect(filesBucketName(multiFilesEnv, "eu")).toBe("stack-files-eu");
    expect(filesBucketByName(multiFilesEnv, "stack-files-eu", null)).toBe(euBucket);
    expect(filesBucketByName(multiFilesEnv, "stack-files", "eu")).toBe(defaultBucket);
    expect(() => filesBucket(multiFilesEnv, "fedramp")).toThrow(/not in GONVEX_ALLOWED_REGIONS/);
    // Fail closed when regional bucket binding is missing
    expect(() => filesBucket({ GONVEX_ALLOWED_REGIONS: "default,eu", FILES: defaultBucket }, "eu")).toThrow(/FILES_EU is not bound/);
    // Single-jurisdiction stack continues using FILES
    const singleEuFiles = { GONVEX_JURISDICTION: "eu", FILES: euBucket, GONVEX_STORAGE_BUCKET: "eu-stack-files" };
    expect(filesBucket(singleEuFiles, "eu")).toBe(euBucket);
    expect(filesBucket(singleEuFiles, null)).toBe(euBucket);
    expect(filesBucketName(singleEuFiles, "eu")).toBe("eu-stack-files");
    expect(() => filesBucket(singleEuFiles, "fedramp")).toThrow(/does not match stack jurisdiction eu/);
  });

  it("upgrades existing gonvex_cf_tenant_regions tables idempotently in real SQLite and measures row cost", async () => {
    const probe = (env as unknown as ProbeEnv).PROBE.getByName("region-upgrade-test");
    const result = await runInDurableObject(probe, (_instance, state) => {
      const sql = new Sql(state.storage);
      // Simulate a pre-existing Control DO table created before `location_hint` existed.
      sql.script(`
        DROP TABLE IF EXISTS gonvex_cf_tenant_regions;
        CREATE TABLE gonvex_cf_tenant_regions (
          project_id TEXT NOT NULL,
          tenant_id TEXT NOT NULL,
          region TEXT,
          recorded_at INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER)),
          PRIMARY KEY (project_id, tenant_id)
        ) WITHOUT ROWID;
      `);
      sql.run("INSERT INTO gonvex_cf_tenant_regions(project_id,tenant_id,region) VALUES($1,$2,$3)", "p1", "legacy-eu", "eu");

      // Additive upgrade runs cleanly and preserves existing rows.
      installRegionSchema(sql);
      // Second run is a clean idempotent no-op.
      installRegionSchema(sql);

      const beforeWrite = sql.mark();
      recordPlacement(sql, "p1", "latam-1", null, "sam");
      const afterWrite = sql.mark();

      const beforeRead = sql.mark();
      const legacy = placementOfTenant(sql, null, "p1", "legacy-eu");
      const latam = placementOfTenant(sql, null, "p1", "latam-1");
      const all = placementsOf(sql, "p1");
      const afterRead = sql.mark();

      return {
        legacy,
        latam,
        allSize: all.size,
        writeCost: { read: afterWrite.read - beforeWrite.read, written: afterWrite.written - beforeWrite.written },
        readCost: { read: afterRead.read - beforeRead.read, written: afterRead.written - beforeRead.written },
      };
    });
    expect(result.legacy).toEqual({ region: "eu", locationHint: null });
    expect(result.latam).toEqual({ region: null, locationHint: "sam" });
    expect(result.allSize).toBe(2);
    expect(result.writeCost.written).toBe(1);
    expect(result.readCost.written).toBe(0);
    expect(result.readCost.read).toBeLessThanOrEqual(4); // 1 + 1 + 2 rows across the three queries
  });

  it("propagates region and locationHint through P03 handleTenantTransfer and fails closed on invalid placement", async () => {
    const stubCalls: FakeStubCall[] = [];
    const baseEnv = {
      GONVEX_DEV_TRANSFER_TARGET: "gonvex-cf-dev-test",
      GONVEX_DEV_TRANSFER_TOKEN: "secret-token",
      GONVEX_DEV_TRANSFER_TENANTS: "devcopy-latam,devcopy-eu",
      GONVEX_ALLOWED_REGIONS: "default,eu",
      TENANT: fakeNamespace(null, [], stubCalls),
    };
    const auth = { authorization: "Bearer secret-token" };

    // Header-based locationHint for LATAM tenant
    const latamRes = await handleTenantTransfer(
      new Request("https://kernel.example/__tenant-transfer/t/devcopy-latam/wipe", {
        method: "POST",
        headers: { ...auth, "x-gonvex-location-hint": "sam" },
        body: "{}",
      }),
      baseEnv as never,
    );
    expect(latamRes?.status).toBe(200);
    expect(await latamRes?.json()).toEqual({ ok: true, jurisdiction: null, options: { locationHint: "sam" } });

    // Query + header regional EU tenant with weur hint
    const euRes = await handleTenantTransfer(
      new Request("https://kernel.example/__tenant-transfer/t/devcopy-eu/wipe?region=eu&locationHint=weur", {
        method: "POST",
        headers: auth,
        body: "{}",
      }),
      baseEnv as never,
    );
    expect(euRes?.status).toBe(200);
    expect(await euRes?.json()).toEqual({ ok: true, jurisdiction: "eu", options: { locationHint: "weur" } });

    expect(stubCalls).toEqual([
      { method: "getByName", name: "devcopy-latam", jurisdiction: null, options: { locationHint: "sam" } },
      { method: "getByName", name: "devcopy-eu", jurisdiction: "eu", options: { locationHint: "weur" } },
    ]);

    // Fail closed (422) on unknown hint, conflicting hint, disallowed region, or conflicting query/header
    const badHint = await handleTenantTransfer(
      new Request("https://kernel.example/__tenant-transfer/t/devcopy-latam/wipe", {
        method: "POST",
        headers: { ...auth, "x-gonvex-location-hint": "mars" },
        body: "{}",
      }),
      baseEnv as never,
    );
    expect(badHint?.status).toBe(422);

    const conflict = await handleTenantTransfer(
      new Request("https://kernel.example/__tenant-transfer/t/devcopy-eu/wipe", {
        method: "POST",
        headers: { ...auth, "x-gonvex-region": "eu", "x-gonvex-location-hint": "sam" },
        body: "{}",
      }),
      baseEnv as never,
    );
    expect(conflict?.status).toBe(422);

    const disallowed = await handleTenantTransfer(
      new Request("https://kernel.example/__tenant-transfer/t/devcopy-eu/wipe", {
        method: "POST",
        headers: { ...auth, "x-gonvex-region": "fedramp" },
        body: "{}",
      }),
      baseEnv as never,
    );
    expect(disallowed?.status).toBe(422);

    const mismatch = await handleTenantTransfer(
      new Request("https://kernel.example/__tenant-transfer/t/devcopy-latam/wipe?locationHint=sam", {
        method: "POST",
        headers: { ...auth, "x-gonvex-location-hint": "apac" },
        body: "{}",
      }),
      baseEnv as never,
    );
    expect(mismatch?.status).toBe(422);

    // None of the 422 requests touched TENANT
    expect(stubCalls).toHaveLength(2);
  });
});
