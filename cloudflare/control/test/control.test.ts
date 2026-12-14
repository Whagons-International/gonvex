import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";
import schema from "../../../rust/crates/store/src/control_schema.sql";
import type { ControlConfig } from "../src/context";
import type { ControlObject } from "../src/control-object";
import { DEFINITION_NAMES } from "../src/definitions";
import { clearJwksCache, verifyExternalToken, type ExchangeTimings, type ExternalAuthConfiguration } from "../src/external-auth";
import { PASSWORD_ROUNDS, derive, hashPassword, verifyPassword } from "../src/password";
import { pbkdf2Sha256 } from "../src/pbkdf2";
import { pbkdf2Sync } from "node:crypto";
import { decryptControlSecret, encryptControlSecret } from "../src/secrets";
import { resolveExternalAccount, type VerifiedExternalIdentity } from "../src/sessions";
import type { Ctx } from "../src/context";
import type { StubTenantObject } from "../test-support/stub-tenant";
import { Client, PASSWORD, dev, login, seed, unique, worker } from "./helpers";

const SERVICE_TOKEN = "gvx_svc_test_gateway_credential";
const SERVICE_PROJECT = "project-service-principal";

const control = () => env.CONTROL.getByName("control") as DurableObjectStub<ControlObject>;
const tenantStub = (id: string) => env.TENANT.getByName(id) as DurableObjectStub<StubTenantObject>;

describe("schema", () => {
  it("loads control_schema.sql unchanged: 36 tables and 1 trigger", async () => {
    const counts = await runInDurableObject(control(), (_instance: ControlObject, state) =>
      state.storage.sql
        .exec<{ type: string; n: number }>("SELECT type, count(*) AS n FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' AND name NOT LIKE '_cf_%' GROUP BY type")
        .toArray(),
    );
    expect(Object.fromEntries(counts.map((row) => [row.type, row.n]))).toMatchObject({ table: 36, trigger: 1 });
    expect(schema).toContain("CREATE TABLE IF NOT EXISTS gonvex_impersonation_grants");
  });

  it("registers the 60 Control function names of the contract", () => {
    expect(DEFINITION_NAMES).toHaveLength(60);
  });
});

describe("passwords (decision 0007)", () => {
  // Produced by the Rust runtime (`hash_password`) for "conformance-password-1".
  const RUST_HASH = "pbkdf2_sha256$210000$kzVCPvFqWe0ZqLxnpflZsw$6JjmaRJDd-g_TKx7pzto2ST_GlagDA77vcXlpjXjz-Q";

  it("verifies a hash the Rust runtime stored, at its own round count", () => {
    expect(verifyPassword("conformance-password-1", RUST_HASH)).toBe(true);
    expect(verifyPassword("conformance-password-2", RUST_HASH)).toBe(false);
  });

  it("hashes in the reference format at 210,000 rounds", () => {
    const hash = hashPassword("a-new-password-1");
    expect(hash).toMatch(/^pbkdf2_sha256\$210000\$[A-Za-z0-9_-]{22}\$[A-Za-z0-9_-]{43}$/);
    expect(PASSWORD_ROUNDS).toBe(210_000);
    expect(verifyPassword("a-new-password-1", hash)).toBe(true);
  });

  it("derives identically in WebAssembly, in plain JavaScript and in node:crypto", () => {
    const cases: Array<[string, number, number, number]> = [["p", 16, 1, 32], ["x".repeat(100), 8, 1000, 32], ["é😀", 0, 3, 20], ["abc", 70, 10, 33], ["k", 16, 2, 64]];
    for (const [password, saltLength, rounds, length] of cases) {
      const salt = new Uint8Array(saltLength).map((_, i) => (i * 37 + 11) & 0xff);
      const bytes = new TextEncoder().encode(password);
      const reference = new Uint8Array(pbkdf2Sync(bytes, salt, rounds, length, "sha256"));
      expect(derive(bytes, salt, rounds, length)).toEqual(reference);
      expect(pbkdf2Sha256(bytes, salt, rounds, length)).toEqual(reference);
    }
    // Inputs larger than the module buffer take the JavaScript path.
    const long = new Uint8Array(5000).fill(7);
    expect(derive(long, new Uint8Array(16), 2, 32)).toEqual(new Uint8Array(pbkdf2Sync(long, new Uint8Array(16), 2, 32, "sha256")));
  });

  it("refuses malformed hashes", () => {
    for (const bad of ["", "pbkdf2_sha256$0$a$b", "bcrypt$1$a$b", "pbkdf2_sha256$x$a$b", "pbkdf2_sha256$1000$a$"]) expect(verifyPassword("x", bad)).toBe(false);
  });

  it("verifies within the 0007 CPU budget", () => {
    const started = performance.now();
    for (let i = 0; i < 3; i++) verifyPassword("conformance-password-1", RUST_HASH);
    const perVerification = (performance.now() - started) / 3;
    console.log(`PBKDF2-SHA256 210k verification: ${perVerification.toFixed(1)} ms per call (local workerd)`);
    expect(perVerification).toBeLessThan(500);
  });
});

describe("WHSEC-2026-101 tenant-admin password reset boundary", () => {
  it("denies a restorable membership in a disabled foreign tenant", async () => {
    const seeded = await seed({ a: ["alice", "initial"], b: ["initial"] });
    const target = seeded.members.initial!;
    await runInDurableObject(tenantStub(seeded.tenants.a!), (instance: StubTenantObject) => {
      const sql = (instance as unknown as { sql: { run(query: string, ...args: unknown[]): void } }).sql;
      sql.run("UPDATE members SET role='owner' WHERE account_id=$1", seeded.members.alice!.accountId);
    });
    await runInDurableObject(control(), (instance: ControlObject) => {
      instance.sql.run("DELETE FROM gonvex_account_passwords WHERE project_id=$1 AND account_id=$2", seeded.project, target.accountId);
      instance.sql.run("DELETE FROM account_identities WHERE project_id=$1 AND account_id=$2", seeded.project, target.accountId);
      instance.sql.run("UPDATE gonvex_runtime_tenants SET status='disabled' WHERE project_id=$1 AND tenant_id=$2", seeded.project, seeded.tenants.b!);
    });
    const caller = await login(seeded.project, seeded.members.alice!.email);
    await caller.client.auth({ project: seeded.project, tenant: seeded.tenants.a, token: caller.session.accessToken });

    const result = await caller.client.call(
      "reducer.call",
      "control.accounts.resetMemberPassword",
      { memberId: target.memberIds.a, newPassword: "replacement-password-1" },
      "disabled-foreign-membership",
    );
    expect.soft(result.error).toContain("this person's login cannot be set by an administrator");
    await runInDurableObject(control(), (instance: ControlObject) => {
      expect.soft(instance.sql.value("SELECT password_hash FROM gonvex_account_passwords WHERE project_id=$1 AND account_id=$2", seeded.project, target.accountId)).toBeUndefined();
    });
  });

  it("refuses existing accounts and checks authoritative relationships", async () => {
    const seeded = await seed({
      a: ["alice", "peer", "initial", "existing", "developer", "external", "race", "revoked", "pending", "adminTarget"],
      b: ["race", "revoked"],
    });
    const tenantA = seeded.tenants.a!;
    const tenantB = seeded.tenants.b!;
    for (const [name, role] of [
      ["alice", "owner"],
      ["peer", "owner"],
      ["adminTarget", "admin"],
      ["initial", "member"],
      ["existing", "member"],
      ["developer", "member"],
      ["external", "member"],
      ["race", "member"],
      ["revoked", "member"],
      ["pending", "member"],
    ] as const) {
      await runInDurableObject(tenantStub(tenantA), (instance: StubTenantObject) => {
        (instance as unknown as { sql: { run(query: string, ...args: unknown[]): void } }).sql.run(
          "UPDATE members SET role=$2 WHERE account_id=$1",
          seeded.members[name]!.accountId,
          role,
        );
      });
    }
    await runInDurableObject(control(), (instance: ControlObject) => {
      for (const name of ["initial", "developer", "external", "race", "revoked", "pending", "adminTarget"]) {
        instance.sql.run("DELETE FROM gonvex_account_passwords WHERE project_id=$1 AND account_id=$2", seeded.project, seeded.members[name]!.accountId);
        instance.sql.run("DELETE FROM account_identities WHERE project_id=$1 AND account_id=$2", seeded.project, seeded.members[name]!.accountId);
      }
      const external = seeded.members.external!;
      instance.sql.run(
        "INSERT INTO account_identities(project_id,account_id,provider,issuer,subject,email,verified_email) VALUES($1,$2,'external-oidc','https://idp.example.test','external-subject',$3,TRUE)",
        seeded.project,
        external.accountId,
        external.email,
      );
      instance.sql.run(
        "INSERT INTO gonvex_project_members(project_id,email,name,role) VALUES($1,$2,'Developer','dev')",
        seeded.project,
        seeded.members.developer!.email,
      );
      instance.sql.run(
        "INSERT INTO gonvex_auth_membership_invitations(project_id,tenant_id,email) VALUES($1,$2,$3)",
        seeded.project,
        tenantB,
        seeded.members.pending!.email,
      );
      // The foreign authoritative rows exist while the asynchronous directory projection does not.
      instance.sql.run("DELETE FROM account_tenant_index WHERE account_id IN ($1,$2) AND tenant_id=$3", seeded.members.race!.accountId, seeded.members.revoked!.accountId, tenantB);
    });
    await runInDurableObject(tenantStub(tenantB), (instance: StubTenantObject) => {
      (instance as unknown as { sql: { run(query: string, ...args: unknown[]): void } }).sql.run(
        "UPDATE members SET status='revoked' WHERE account_id=$1",
        seeded.members.revoked!.accountId,
      );
    });

    const caller = await login(seeded.project, seeded.members.alice!.email);
    await caller.client.auth({ project: seeded.project, tenant: tenantA, token: caller.session.accessToken });
    // The connection still says owner, but the authoritative row now says admin.
    await runInDurableObject(tenantStub(tenantA), (instance: StubTenantObject) => {
      (instance as unknown as { sql: { run(query: string, ...args: unknown[]): void } }).sql.run(
        "UPDATE members SET role='admin' WHERE account_id=$1",
        seeded.members.alice!.accountId,
      );
    });
    const sessions = new Map<string, Awaited<ReturnType<typeof login>>>();
    for (const name of ["peer", "existing"]) {
      sessions.set(name, await login(seeded.project, seeded.members[name]!.email));
    }
    const state = (name: string) => runInDurableObject(control(), (instance: ControlObject) => ({
      password: instance.sql.value<string | null>(
        "SELECT password_hash FROM gonvex_account_passwords WHERE project_id=$1 AND account_id=$2",
        seeded.project,
        seeded.members[name]!.accountId,
      ) ?? null,
      revoked: instance.sql.value<number>(
        `SELECT (SELECT count(*) FROM gonvex_auth_sessions WHERE project_id=$1 AND account_id=$2 AND revoked_at IS NOT NULL)
              +(SELECT count(*) FROM gonvex_auth_refresh_tokens WHERE project_id=$1 AND account_id=$2 AND revoked_at IS NOT NULL)`,
        seeded.project,
        seeded.members[name]!.accountId,
      ),
    }));
    const reset = (name: string, key: string) => caller.client.call(
      "reducer.call",
      "control.accounts.resetMemberPassword",
      { memberId: seeded.members[name]!.memberIds.a, newPassword: "replacement-password-1" },
      key,
    );

    const recovery = "invalid arguments: this person's login cannot be set by an administrator";
    for (const name of ["existing", "developer", "external", "race", "revoked", "pending", "adminTarget", "alice", "peer"] as const) {
      const before = await state(name);
      expect.soft((await reset(name, `reset-${name}`)).error, name).toBe(recovery);
      expect.soft(await state(name), name).toEqual(before);
      const live = sessions.get(name);
      if (live) expect(await live.client.auth({ project: seeded.project, token: live.session.accessToken, controlOnly: true })).toMatchObject({ type: "auth.result" });
    }

    const before = await state("initial");
    expect((await reset("initial", "reset-initial")).error).toBe(recovery);
    const resetCost = await runInDurableObject(control(), (instance: ControlObject) => instance.lastCost);
    console.log(`costs: resetMemberPassword ${JSON.stringify(resetCost)}`);
    const after = await state("initial");
    expect(before.password).toBeNull();
    expect(after).toEqual(before);
  });

  it("provisions an unverified password login without later verified-email auto-binding", async () => {
    const seeded = await seed({ a: ["alice", "existing"] });
    const caller = await login(seeded.project, seeded.members.alice!.email);
    await caller.client.auth({ project: seeded.project, tenant: seeded.tenants.a, token: caller.session.accessToken });
    const email = `${unique("provisioned")}@example.test`;
    const created = await caller.client.call(
      "reducer.call",
      "control.accounts.provisionMemberLogin",
      { email, name: "Provisioned", password: "provisioned-password-1", role: "member", permissions: {} },
      "provision-new",
    );
    expect(created.error).toBeUndefined();
    const accountId = (created.result as { accountId: string }).accountId;
    expect.soft((await login(seeded.project, email, "provisioned-password-1")).session).toMatchObject({
      activeTenantId: seeded.tenants.a,
      account: { emailVerified: false },
    });

    const { resolveExternalAccount } = await import("../src/sessions");
    await runInDurableObject(control(), (instance: ControlObject) => {
      expect.soft(instance.sql.get("SELECT verified_email FROM account_identities WHERE project_id=$1 AND account_id=$2 AND provider='password'", seeded.project, accountId)).toEqual({ verified_email: 0 });
      instance.sql.run("INSERT INTO gonvex_auth_providers(project_id,provider,enabled,signup_mode) VALUES($1,'external-oidc',TRUE,'personal')", seeded.project);
      type Internals = { context(): Parameters<typeof import("../src/sessions").resolveExternalAccount>[0] };
      const ctx = (instance as unknown as Internals).context();
      expect.soft(() => instance.sql.tx(() => resolveExternalAccount(ctx, seeded.project, {
        provider: "external-oidc", issuer: "https://idp.example.test", subject: "victim-subject", email,
        emailVerified: true, name: "Victim", picture: "", signInProvider: "external-oidc", authTime: Date.now(),
      }))).toThrow("explicit identity linking is required");
    });

    const existing = await caller.client.call(
      "reducer.call",
      "control.accounts.provisionMemberLogin",
      { email: seeded.members.existing!.email, name: "Existing", password: "provisioned-password-2", role: "member", permissions: {} },
      "provision-existing",
    );
    expect(existing.error).toBe("invalid arguments: this account already exists; invite it instead of provisioning its login");

    const developerEmail = `${unique("project-developer")}@example.test`;
    await runInDurableObject(control(), (instance: ControlObject) => {
      instance.sql.run(
        "INSERT INTO gonvex_project_members(project_id,email,name,role) VALUES($1,$2,'Project Developer','dev')",
        seeded.project,
        developerEmail,
      );
    });
    const developer = await caller.client.call(
      "reducer.call",
      "control.accounts.provisionMemberLogin",
      { email: developerEmail, name: "Project Developer", password: "provisioned-password-3", role: "member", permissions: {} },
      "provision-developer",
    );
    expect(developer.error).toBe("invalid arguments: this account already exists; invite it instead of provisioning its login");
  });
});

describe("provider secrets (C.3.3)", () => {
  // Rust `encrypt_control_secret("apple-secret")` with GONVEX_DASHBOARD_SESSION_SECRET="conformance-control-secret".
  const RUST_BLOB = "C174B95172DB2B13C43E243FA66A61D3C9786A567A480EEAA615D583EADFBA2CADBA530D4CE4EBFE";

  it("decrypts a blob the Rust runtime stored", () => {
    expect(decryptControlSecret("conformance-control-secret", new Uint8Array(Buffer.from(RUST_BLOB, "hex")))).toBe("apple-secret");
  });

  it("round-trips and fails closed", () => {
    const blob = encryptControlSecret("k", "secret value");
    expect(decryptControlSecret("k", blob)).toBe("secret value");
    expect(() => decryptControlSecret("other", blob)).toThrow("provider credential decryption failed");
    expect(() => decryptControlSecret("k", new Uint8Array(5))).toThrow("stored provider credential is invalid");
    expect(() => encryptControlSecret(undefined, "x")).toThrow("GONVEX_DASHBOARD_SESSION_SECRET is required to store provider credentials");
  });
});

describe("external tokens (C.3.4)", () => {
  const ISSUER = "https://issuer.gonvex.test";
  const JWKS = "https://keys.gonvex.test/jwks";

  async function keyPair(kid: string) {
    const pair = (await crypto.subtle.generateKey(
      { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    const jwk = (await crypto.subtle.exportKey("jwk", pair.publicKey)) as JsonWebKey;
    return { pair, jwk: { kty: "RSA", n: jwk.n, e: jwk.e, kid, alg: "RS256" } };
  }

  async function sign(key: CryptoKey, kid: string, claims: Record<string, unknown>, alg = "RS256"): Promise<string> {
    const header = Buffer.from(JSON.stringify({ alg, kid, typ: "JWT" })).toString("base64url");
    const payload = Buffer.from(JSON.stringify(claims)).toString("base64url");
    const signature = await crypto.subtle.sign("RSASSA-PKCS1-v1_5", key, new TextEncoder().encode(`${header}.${payload}`));
    return `${header}.${payload}.${Buffer.from(signature).toString("base64url")}`;
  }

  const config: ControlConfig = { servicePrincipals: [], runtimeVersion: "test" };
  const oidc: ExternalAuthConfiguration = {
    provider: "external-oidc",
    issuer: ISSUER,
    audience: "app",
    jwksUrl: JWKS,
    firebaseTenantId: "",
    signupMode: "personal",
    firebaseProjectId: "",
    firebaseAdminCredentials: null,
  };

  it("verifies RS256 with the JWKS, refetching once for an unknown kid", async () => {
    clearJwksCache();
    const first = await keyPair("k1");
    const second = await keyPair("k2");
    let served = [first.jwk];
    let fetches = 0;
    const fetcher = (async () => {
      fetches++;
      return Response.json({ keys: served }, { headers: { "cache-control": "public, max-age=600" } });
    }) as typeof fetch;
    const now = Math.floor(Date.now() / 1000);
    const claims = { iss: ISSUER, aud: "app", sub: " user-1 ", iat: now, exp: now + 600, email: " Ada@Example.TEST ", email_verified: "true", name: " Ada ", picture: "p" };
    const identity = await verifyExternalToken(config, fetcher, oidc, await sign(first.pair.privateKey, "k1", claims));
    expect(identity).toMatchObject({ provider: "external-oidc", subject: "user-1", email: "ada@example.test", emailVerified: true, name: "Ada", signInProvider: "external-oidc", authTime: 0 });
    const proven = await verifyExternalToken(config, fetcher, oidc, await sign(first.pair.privateKey, "k1", { ...claims, auth_time: now - 120 }));
    expect(proven.authTime).toBe(now - 120);
    expect(fetches).toBe(1);
    await verifyExternalToken(config, fetcher, oidc, await sign(first.pair.privateKey, "k1", claims));
    expect(fetches).toBe(1); // cached for max-age
    served = [first.jwk, second.jwk];
    await verifyExternalToken(config, fetcher, oidc, await sign(second.pair.privateKey, "k2", claims));
    expect(fetches).toBe(2); // unknown kid forced one refetch
  });

  it("verifies ES256 and EdDSA tokens for external-oidc and rejects them for firebase or alg mismatches", async () => {
    clearJwksCache();
    const ecPair = (await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"])) as CryptoKeyPair;
    const ecPub = (await crypto.subtle.exportKey("jwk", ecPair.publicKey)) as JsonWebKey;
    const ecJwk = { kty: "EC", crv: "P-256", x: ecPub.x, y: ecPub.y, kid: "es256-k1", alg: "ES256", use: "sig" };

    const edPair = (await crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
    const edPub = (await crypto.subtle.exportKey("jwk", edPair.publicKey)) as JsonWebKey;
    const edJwk = { kty: "OKP", crv: "Ed25519", x: edPub.x, kid: "ed25519-k1", alg: "EdDSA", use: "sig" };

    const fetcher = (async () => Response.json({ keys: [ecJwk, edJwk] })) as typeof fetch;
    const signWith = async (key: CryptoKey, alg: "ES256" | "EdDSA", kid: string, claims: Record<string, unknown>) => {
      const header = Buffer.from(JSON.stringify({ alg, kid, typ: "JWT" })).toString("base64url");
      const payload = Buffer.from(JSON.stringify(claims)).toString("base64url");
      const sigAlg = alg === "ES256" ? { name: "ECDSA", hash: "SHA-256" } : { name: "Ed25519" };
      const signature = await crypto.subtle.sign(sigAlg, key, new TextEncoder().encode(`${header}.${payload}`));
      return `${header}.${payload}.${Buffer.from(signature).toString("base64url")}`;
    };

    const now = Math.floor(Date.now() / 1000);
    const claims = { iss: ISSUER, aud: "app", sub: "usr_123", iat: now, exp: now + 600, email: "gab@whagons.test", email_verified: true, name: "Gab" };

    const esToken = await signWith(ecPair.privateKey, "ES256", "es256-k1", claims);
    const esIdentity = await verifyExternalToken(config, fetcher, oidc, esToken);
    expect(esIdentity).toMatchObject({ provider: "external-oidc", subject: "usr_123", email: "gab@whagons.test", emailVerified: true, name: "Gab" });

    const edToken = await signWith(edPair.privateKey, "EdDSA", "ed25519-k1", claims);
    const edIdentity = await verifyExternalToken(config, fetcher, oidc, edToken);
    expect(edIdentity).toMatchObject({ provider: "external-oidc", subject: "usr_123", email: "gab@whagons.test", emailVerified: true });

    // Tampered signature must fail
    const badSig = `${esToken.slice(0, -4)}AAAA`;
    await expect(verifyExternalToken(config, fetcher, oidc, badSig)).rejects.toThrow("external identity token is invalid");

    // Algorithm mismatch between JWT header and JWK must fail
    const wrongAlgHeader = Buffer.from(JSON.stringify({ alg: "EdDSA", kid: "es256-k1", typ: "JWT" })).toString("base64url");
    await expect(verifyExternalToken(config, fetcher, oidc, `${wrongAlgHeader}.${esToken.split(".")[1]}.${esToken.split(".")[2]}`))
      .rejects.toThrow("external identity token is invalid");

    // Firebase provider stays RS256-only
    const firebase = { ...oidc, provider: "firebase", firebaseProjectId: "demo-x" };
    await expect(verifyExternalToken(config, fetcher, firebase, esToken)).rejects.toThrow("external identity token is invalid");
    await expect(verifyExternalToken(config, fetcher, firebase, edToken)).rejects.toThrow("external identity token is invalid");
  });

  it("keys Microsoft identities by tid and oid and requires xms_edov for verified email", async () => {
    clearJwksCache();
    const { pair, jwk } = await keyPair("microsoft-key");
    const tenant = "11111111-1111-4111-8111-111111111111";
    const object = "22222222-2222-4222-8222-222222222222";
    const issuer = `https://login.microsoftonline.com/${tenant}/v2.0`;
    const microsoft = { ...oidc, provider: "microsoft", issuer };
    const fetcher = (async () => Response.json({ keys: [jwk] })) as typeof fetch;
    const now = Math.floor(Date.now() / 1000);
    const claims = {
      iss: issuer,
      aud: "app",
      sub: "application-specific-subject",
      tid: tenant,
      oid: object,
      iat: now,
      exp: now + 600,
      email: "Victim@Example.TEST",
      email_verified: true,
    };

    const unverified = await verifyExternalToken(config, fetcher, microsoft, await sign(pair.privateKey, "microsoft-key", claims));
    expect(unverified).toMatchObject({ issuer: tenant, subject: object, email: "victim@example.test", emailVerified: false });

    clearJwksCache();
    const stringFlag = await verifyExternalToken(
      config,
      fetcher,
      microsoft,
      await sign(pair.privateKey, "microsoft-key", { ...claims, xms_edov: "true" }),
    );
    expect(stringFlag.emailVerified).toBe(false);

    clearJwksCache();
    const preferredUsernameOnly = await verifyExternalToken(
      config,
      fetcher,
      microsoft,
      await sign(pair.privateKey, "microsoft-key", {
        ...claims,
        email: undefined,
        preferred_username: "victim@example.test",
        xms_edov: true,
      }),
    );
    expect(preferredUsernameOnly).toMatchObject({ email: "", emailVerified: false });

    clearJwksCache();
    const verified = await verifyExternalToken(
      config,
      fetcher,
      microsoft,
      await sign(pair.privateKey, "microsoft-key", { ...claims, xms_edov: true }),
    );
    expect(verified).toMatchObject({ issuer: tenant, subject: object, emailVerified: true });
  });

  it("authorizes Google email linking only for Gmail or a matching hosted domain", async () => {
    clearJwksCache();
    const { pair, jwk } = await keyPair("google-key");
    const google = { ...oidc, provider: "google", issuer: "https://accounts.google.com" };
    const fetcher = (async () => Response.json({ keys: [jwk] })) as typeof fetch;
    const now = Math.floor(Date.now() / 1000);
    const claims = {
      iss: google.issuer,
      aud: "app",
      sub: "google-subject",
      iat: now,
      exp: now + 600,
      email: "Victim@Example.TEST",
      email_verified: true,
    };

    const thirdParty = await verifyExternalToken(config, fetcher, google, await sign(pair.privateKey, "google-key", claims));
    expect(thirdParty).toMatchObject({ email: "victim@example.test", emailVerified: false });

    const workspace = await verifyExternalToken(
      config,
      fetcher,
      google,
      await sign(pair.privateKey, "google-key", { ...claims, hd: "EXAMPLE.test" }),
    );
    expect(workspace.emailVerified).toBe(true);

    const gmail = await verifyExternalToken(
      config,
      fetcher,
      google,
      await sign(pair.privateKey, "google-key", { ...claims, email: "victim@googlemail.com" }),
    );
    expect(gmail.emailVerified).toBe(true);

    const stringFlag = await verifyExternalToken(
      config,
      fetcher,
      google,
      await sign(pair.privateKey, "google-key", { ...claims, email: "victim@gmail.com", email_verified: "true" }),
    );
    expect(stringFlag.emailVerified).toBe(false);
  });

  it("maps each failure to the reference's error", async () => {
    clearJwksCache();
    const { pair, jwk } = await keyPair("k1");
    const other = await keyPair("k1");
    const fetcher = (async () => Response.json({ keys: [jwk] })) as typeof fetch;
    const now = Math.floor(Date.now() / 1000);
    const good = { iss: ISSUER, aud: "app", sub: "u", iat: now, exp: now + 600 };
    const attempt = async (token: string, configuration = oidc) => {
      try {
        await verifyExternalToken(config, fetcher, configuration, token);
        return "ok";
      } catch (error) {
        return (error as Error).message;
      }
    };
    expect(await attempt(await sign(pair.privateKey, "k1", { ...good, iss: "https://other" }))).toBe("external identity token issuer is invalid");
    expect(await attempt(await sign(pair.privateKey, "k1", { ...good, aud: ["x", "app"] }))).toBe("ok");
    expect(await attempt(await sign(pair.privateKey, "k1", { ...good, aud: "x" }))).toBe("external identity token audience is invalid");
    expect(await attempt(await sign(pair.privateKey, "k1", { ...good, exp: now - 31 }))).toBe("external identity token is expired");
    expect(await attempt(await sign(pair.privateKey, "k1", { ...good, exp: now - 10 }))).toBe("ok"); // 30 s leeway
    expect(await attempt(await sign(pair.privateKey, "k1", { ...good, iat: now + 120 }))).toBe("external identity token is invalid");
    expect(await attempt(await sign(pair.privateKey, "k1", { ...good, sub: " " }))).toBe("external identity token subject is missing");
    expect(await attempt(await sign(other.pair.privateKey, "k1", good))).toBe("external identity token is invalid");
    expect(await attempt(await sign(pair.privateKey, "k1", good, "HS256"))).toBe("external identity token is invalid");
    const { exp: _exp, ...noExp } = good;
    expect(await attempt(await sign(pair.privateKey, "k1", noExp))).toBe("external identity token is invalid");
    expect(await attempt("x.y.z")).toBe("external identity token is invalid");
    expect(await attempt(await sign(pair.privateKey, "k1", good), { ...oidc, jwksUrl: "https://localhost/keys" })).toBe("external identity JWKS endpoint is unsafe");
    const firebase = { ...oidc, provider: "firebase", firebaseTenantId: "tenant-1" };
    expect(await attempt(await sign(pair.privateKey, "k1", { ...good, auth_time: now, firebase: { tenant: "other" } }), firebase)).toBe("Firebase tenant does not match this auth realm");
    expect(await attempt(await sign(pair.privateKey, "k1", good), firebase)).toBe("external identity token is invalid"); // auth_time required
  });

  it("checks Firebase accounts:lookup when admin credentials are configured", async () => {
    clearJwksCache();
    const { pair, jwk } = await keyPair("k1");
    const service = (await crypto.subtle.generateKey(
      { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    const pkcs8 = Buffer.from(await crypto.subtle.exportKey("pkcs8", service.privateKey)).toString("base64");
    const credentials = JSON.stringify({ project_id: "demo-x", client_email: "svc@demo-x.iam.test", private_key: `-----BEGIN PRIVATE KEY-----\n${pkcs8}\n-----END PRIVATE KEY-----\n` });
    let user: Record<string, unknown> = { localId: "uid-1", disabled: false, validSince: "0" };
    const calls: string[] = [];
    const fetcher = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      calls.push(url);
      if (url === JWKS) return Response.json({ keys: [jwk] });
      if (url === "https://token.gonvex.test") {
        const assertion = new URLSearchParams(String(init?.body)).get("assertion")!;
        const [h, p, s] = assertion.split(".");
        const ok = await crypto.subtle.verify("RSASSA-PKCS1-v1_5", service.publicKey, Buffer.from(s!, "base64url"), new TextEncoder().encode(`${h}.${p}`));
        return ok ? Response.json({ access_token: "access" }) : new Response("bad", { status: 401 });
      }
      if (url === "https://identity.gonvex.test/v1/projects/demo-x/accounts:lookup") return Response.json({ users: [user] });
      return new Response("unexpected", { status: 500 });
    }) as typeof fetch;
    const firebase: ExternalAuthConfiguration = {
      ...oidc,
      provider: "firebase",
      issuer: "https://securetoken.google.com/demo-x",
      audience: "demo-x",
      firebaseProjectId: "demo-x",
      firebaseAdminCredentials: credentials,
    };
    const lookupConfig: ControlConfig = { ...config, googleTokenUrl: "https://token.gonvex.test", identityToolkitUrl: "https://identity.gonvex.test" };
    const now = Math.floor(Date.now() / 1000);
    const token = await sign(pair.privateKey, "k1", { iss: firebase.issuer, aud: "demo-x", sub: "uid-1", iat: now, exp: now + 600, auth_time: now - 100, firebase: { sign_in_provider: "google.com" } });
    expect((await verifyExternalToken(lookupConfig, fetcher, firebase, token)).signInProvider).toBe("google.com");
    expect(calls).toContain("https://identity.gonvex.test/v1/projects/demo-x/accounts:lookup");
    user = { localId: "uid-1", validSince: String(now) };
    await expect(verifyExternalToken(lookupConfig, fetcher, firebase, token)).rejects.toThrow("Firebase account is disabled or its sessions were revoked");
    user = { localId: "uid-1", disabled: true };
    await expect(verifyExternalToken(lookupConfig, fetcher, firebase, token)).rejects.toThrow("Firebase account is disabled or its sessions were revoked");
    await expect(verifyExternalToken(lookupConfig, fetcher, { ...firebase, firebaseAdminCredentials: "{}" }, token)).rejects.toThrow("Firebase account status is unavailable");
  });

  it("X17h: the account-check hook runs after the token is verified and before accounts:lookup, never for a bad token", async () => {
    clearJwksCache();
    const { pair, jwk } = await keyPair("k1");
    const service = (await crypto.subtle.generateKey(
      { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    const pkcs8 = Buffer.from(await crypto.subtle.exportKey("pkcs8", service.privateKey)).toString("base64");
    const credentials = JSON.stringify({ project_id: "demo-x", client_email: "svc-hook@demo-x.iam.test", private_key: `-----BEGIN PRIVATE KEY-----\n${pkcs8}\n-----END PRIVATE KEY-----\n` });
    let user: Record<string, unknown> = { localId: "uid-1", disabled: false, validSince: "0" };
    const calls: string[] = [];
    const fetcher = (async (input: RequestInfo | URL) => {
      const url = String(input);
      calls.push(url);
      if (url === JWKS) return Response.json({ keys: [jwk] });
      if (url === "https://token.gonvex.test") return Response.json({ access_token: "access" });
      if (url === "https://identity.gonvex.test/v1/projects/demo-x/accounts:lookup") return Response.json({ users: [user] });
      return new Response("unexpected", { status: 500 });
    }) as typeof fetch;
    const firebase: ExternalAuthConfiguration = { ...oidc, provider: "firebase", issuer: "https://securetoken.google.com/demo-x", audience: "demo-x", firebaseProjectId: "demo-x", firebaseAdminCredentials: credentials };
    const lookupConfig: ControlConfig = { ...config, googleTokenUrl: "https://token.gonvex.test", identityToolkitUrl: "https://identity.gonvex.test" };
    const now = Math.floor(Date.now() / 1000);
    const claims = { iss: firebase.issuer, aud: "demo-x", sub: "uid-1", iat: now, exp: now + 600, auth_time: now - 100, firebase: {} };
    const seen: Array<{ subject: string; lookupsBefore: number }> = [];
    const hooks = { beforeAccountCheck: (identity: { subject: string }) => { seen.push({ subject: identity.subject, lookupsBefore: calls.filter((u) => u.endsWith("accounts:lookup")).length }); } };
    await verifyExternalToken(lookupConfig, fetcher, firebase, await sign(pair.privateKey, "k1", claims), undefined, hooks);
    expect(seen).toEqual([{ subject: "uid-1", lookupsBefore: 0 }]);
    expect(calls.filter((u) => u.endsWith("accounts:lookup"))).toHaveLength(1);
    // A disabled account: the hook ran (read-only work may have started), the verification still fails.
    user = { localId: "uid-1", disabled: true };
    await expect(verifyExternalToken(lookupConfig, fetcher, firebase, await sign(pair.privateKey, "k1", claims), undefined, hooks)).rejects.toThrow("Firebase account is disabled or its sessions were revoked");
    expect(seen).toHaveLength(2);
    // A token that fails verification never reaches the hook.
    await expect(verifyExternalToken(lookupConfig, fetcher, firebase, await sign(pair.privateKey, "k1", { ...claims, aud: "other" }), undefined, hooks)).rejects.toThrow();
    await expect(verifyExternalToken(lookupConfig, fetcher, firebase, await sign(pair.privateKey, "k1", { ...claims, exp: now - 100 }), undefined, hooks)).rejects.toThrow();
    expect(seen).toHaveLength(2);
  });

  it("X14: reuses the service-account access token until it expires; the lookup still runs every time", async () => {
    clearJwksCache();
    const { pair, jwk } = await keyPair("k1");
    const service = (await crypto.subtle.generateKey(
      { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    const pkcs8 = Buffer.from(await crypto.subtle.exportKey("pkcs8", service.privateKey)).toString("base64");
    const credentials = JSON.stringify({ project_id: "demo-x", client_email: "svc@demo-x.iam.test", private_key: `-----BEGIN PRIVATE KEY-----\n${pkcs8}\n-----END PRIVATE KEY-----\n` });
    let issued = 0;
    let rejectToken: string | undefined;
    const lookups: string[] = [];
    const fetcher = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === JWKS) return Response.json({ keys: [jwk] });
      if (url === "https://token.gonvex.test") return Response.json({ access_token: `access-${++issued}`, expires_in: 3599 });
      if (url === "https://identity.gonvex.test/v1/projects/demo-x/accounts:lookup") {
        const bearer = String(new Headers(init?.headers).get("authorization")).slice("Bearer ".length);
        lookups.push(bearer);
        if (bearer === rejectToken) return new Response("expired", { status: 401 });
        return Response.json({ users: [{ localId: "uid-1", disabled: false, validSince: "0" }] });
      }
      return new Response("unexpected", { status: 500 });
    }) as typeof fetch;
    const firebase: ExternalAuthConfiguration = {
      ...oidc, provider: "firebase", issuer: "https://securetoken.google.com/demo-x", audience: "demo-x", firebaseProjectId: "demo-x", firebaseAdminCredentials: credentials,
    };
    const lookupConfig: ControlConfig = { ...config, googleTokenUrl: "https://token.gonvex.test", identityToolkitUrl: "https://identity.gonvex.test" };
    const now = Math.floor(Date.now() / 1000);
    const token = await sign(pair.privateKey, "k1", { iss: firebase.issuer, aud: "demo-x", sub: "uid-1", iat: now, exp: now + 600, auth_time: now - 100, firebase: { sign_in_provider: "google.com" } });
    const first: ExchangeTimings = {}, second: ExchangeTimings = {};
    await verifyExternalToken(lookupConfig, fetcher, firebase, token, first);
    await verifyExternalToken(lookupConfig, fetcher, firebase, token, second);
    expect(issued).toBe(1);
    expect(lookups).toEqual(["access-1", "access-1"]);
    expect([first.accessTokenCached, second.accessTokenCached]).toEqual([false, true]);
    expect(typeof second.lookupMs).toBe("number");
    // Google stops accepting the cached token: it is dropped and the lookup retried once with a fresh one.
    rejectToken = "access-1";
    await verifyExternalToken(lookupConfig, fetcher, firebase, token);
    expect(issued).toBe(2);
    expect(lookups.slice(2)).toEqual(["access-1", "access-2"]);
    // Other credentials (a rotated key) never reuse that token.
    await verifyExternalToken(lookupConfig, fetcher, { ...firebase, firebaseAdminCredentials: credentials.replace("svc@", "svc2@") }, token);
    expect(issued).toBe(3);
  });
});

describe("Microsoft account linking (WHSEC-2026-102)", () => {
  const microsoftIdentity = (email: string, emailVerified: boolean, subject: string): VerifiedExternalIdentity => ({
    provider: "microsoft",
    issuer: "11111111-1111-4111-8111-111111111111",
    subject,
    email,
    emailVerified,
    name: "Microsoft user",
    picture: "",
    signInProvider: "microsoft",
    authTime: Math.floor(Date.now() / 1000),
  });

  it("requires explicit linking when a new Microsoft subject presents an existing unverified email", async () => {
    const created = await dev<{ project: { id: string } }>("POST", "/dev/projects", { name: "microsoft-link-denial", databaseMode: "multiTenant" });
    const project = created.project.id;
    const email = `${unique("victim")}@control.test`;
    await dev("POST", "/dev/internal/e2e/members", { projectId: project, email, password: PASSWORD, accountOnly: true });

    await runInDurableObject(control(), (instance: ControlObject) => {
      const ctx = (instance as unknown as { context(): Ctx }).context();
      ctx.sql.run("INSERT INTO gonvex_auth_providers(project_id,provider,enabled,signup_mode) VALUES($1,'microsoft',TRUE,'personal')", project);
      const before = ctx.sql.mark();
      expect(() => ctx.sql.tx(() => resolveExternalAccount(ctx, project, microsoftIdentity(email, false, "new-object-id"))))
        .toThrow("Sign in with your existing method, then link this provider");
      const after = ctx.sql.mark();
      expect(after.read - before.read).toBeGreaterThan(0);
      expect(after.written - before.written).toBe(0);
    });
  });

  it("allows a new unverified Microsoft email and keeps its linked subject working", async () => {
    const created = await dev<{ project: { id: string } }>("POST", "/dev/projects", { name: "microsoft-new-account", databaseMode: "multiTenant" });
    const project = created.project.id;
    const email = `${unique("new-microsoft")}@control.test`;

    await runInDurableObject(control(), (instance: ControlObject) => {
      const ctx = (instance as unknown as { context(): Ctx }).context();
      ctx.sql.run("INSERT INTO gonvex_auth_providers(project_id,provider,enabled,signup_mode) VALUES($1,'microsoft',TRUE,'personal')", project);
      const legacy = microsoftIdentity(email, false, "application-specific-subject");
      legacy.issuer = "https://login.microsoftonline.com/11111111-1111-4111-8111-111111111111/v2.0";
      const first = ctx.sql.tx(() => resolveExternalAccount(ctx, project, legacy));
      const canonical = {
        ...microsoftIdentity(email, false, "stable-object-id"),
        legacyIssuer: legacy.issuer,
        legacySubject: legacy.subject,
      };
      const beforeMigration = ctx.sql.mark();
      const second = ctx.sql.tx(() => resolveExternalAccount(ctx, project, canonical));
      const afterMigration = ctx.sql.mark();
      const third = ctx.sql.tx(() => resolveExternalAccount(ctx, project, canonical));
      expect(second.id).toBe(first.id);
      expect(third.id).toBe(first.id);
      expect(afterMigration.read - beforeMigration.read).toBeGreaterThan(0);
      expect(afterMigration.written - beforeMigration.written).toBeGreaterThan(0);
      expect(ctx.sql.value<number>("SELECT count(*) FROM account_identities WHERE project_id=$1 AND provider='microsoft' AND issuer=$2 AND subject=$3", project, canonical.issuer, canonical.subject)).toBe(1);
      expect(ctx.sql.value<number>("SELECT count(*) FROM accounts WHERE auth_realm_id=$1 AND lower(email)=lower($2)", project, email)).toBe(1);
    });
  });
});

describe("Google account linking (WHSEC-2026-102)", () => {
  const googleIdentity = (email: string, emailVerified: boolean, subject: string): VerifiedExternalIdentity => ({
    provider: "google",
    issuer: "https://accounts.google.com",
    subject,
    email,
    emailVerified,
    name: "Google user",
    picture: "",
    signInProvider: "google",
    authTime: Math.floor(Date.now() / 1000),
  });

  it("requires explicit linking for a non-authoritative Google email already in use", async () => {
    const created = await dev<{ project: { id: string } }>("POST", "/dev/projects", { name: "google-link-denial", databaseMode: "multiTenant" });
    const project = created.project.id;
    const email = `${unique("google-victim")}@control.test`;
    await dev("POST", "/dev/internal/e2e/members", { projectId: project, email, password: PASSWORD, accountOnly: true });

    await runInDurableObject(control(), (instance: ControlObject) => {
      const ctx = (instance as unknown as { context(): Ctx }).context();
      ctx.sql.run("INSERT INTO gonvex_auth_providers(project_id,provider,enabled,signup_mode) VALUES($1,'google',TRUE,'personal')", project);
      expect(() => ctx.sql.tx(() => resolveExternalAccount(ctx, project, googleIdentity(email, false, "new-google-subject"))))
        .toThrow("Sign in with your existing method, then link this provider");
      expect(ctx.sql.value<number>("SELECT count(*) FROM account_identities WHERE project_id=$1 AND provider='google'", project)).toBe(0);

      const linked = ctx.sql.tx(() => resolveExternalAccount(ctx, project, googleIdentity(email, true, "authoritative-google-subject")));
      expect(linked.email).toBe(email);
      expect(ctx.sql.value<number>("SELECT count(*) FROM accounts WHERE auth_realm_id=$1 AND lower(email)=lower($2)", project, email)).toBe(1);
    });
  });
});

describe("non-authoritative provider error privacy (WHSEC-2026-102)", () => {
  it.each(["microsoft", "google"])("returns the same invite-only outcome for occupied and unused %s emails", async (provider) => {
    const created = await dev<{ project: { id: string } }>("POST", "/dev/projects", { name: `${provider}-link-privacy`, databaseMode: "multiTenant" });
    const project = created.project.id;
    const occupied = `${unique(`${provider}-occupied`)}@control.test`;
    await dev("POST", "/dev/internal/e2e/members", { projectId: project, email: occupied, password: PASSWORD, accountOnly: true });

    await runInDurableObject(control(), (instance: ControlObject) => {
      const ctx = (instance as unknown as { context(): Ctx }).context();
      ctx.sql.run("INSERT INTO gonvex_auth_providers(project_id,provider,enabled,signup_mode) VALUES($1,$2,TRUE,'inviteOnly')", project, provider);
      const identity = (email: string, subject: string): VerifiedExternalIdentity => ({
        provider,
        issuer: provider === "google" ? "https://accounts.google.com" : "11111111-1111-4111-8111-111111111111",
        subject,
        email,
        emailVerified: false,
        name: `${provider} user`,
        picture: "",
        signInProvider: provider,
        authTime: Math.floor(Date.now() / 1000),
      });
      const outcome = (email: string, subject: string) => {
        try {
          ctx.sql.tx(() => resolveExternalAccount(ctx, project, identity(email, subject)));
          return "success";
        } catch (error) {
          return (error as Error).message;
        }
      };
      expect(outcome(occupied, "occupied-subject")).toBe("invalid arguments: Sign in with your existing method, then link this provider");
      expect(outcome(`${unique(`${provider}-unused`)}@control.test`, "unused-subject")).toBe("invalid arguments: Sign in with your existing method, then link this provider");
    });
  });
});

describe("X17f sign-in tenant list reuses the last admission while the directory row is unchanged", () => {
  it("admits the active tenant live every time; the rest of the list is served from the cache until the row changes", async () => {
    const { fixtureSpans } = await import("../../kernel/delivery/spans");
    (await import("../src/sessions")).clearAdmissionCache();
    const seeded = await seed({ a: ["sid"], b: ["sid"] });
    const admits = async () => {
      fixtureSpans(true);
      try { await login(seeded.project, seeded.members.sid!.email); return fixtureSpans(false).find((line) => line.name === "control.auth")!.fields.admits; }
      finally { fixtureSpans(false); }
    };
    expect(await admits()).toBe(2);
    expect(await admits()).toBe(1);
    // A membership revision bump invalidates.
    await runInDurableObject(control(), (instance: ControlObject) => {
      instance.sql.run("UPDATE account_tenant_index SET tenant_membership_revision=tenant_membership_revision+1");
    });
    expect(await admits()).toBe(2);
    expect(await admits()).toBe(1);
    // So does any new projection of the row (same revision, new updated_at), and a member id change.
    await runInDurableObject(control(), (instance: ControlObject) => { instance.sql.run("UPDATE account_tenant_index SET updated_at=updated_at+1"); });
    expect(await admits()).toBe(2);
    await runInDurableObject(control(), (instance: ControlObject) => { instance.sql.run("UPDATE account_tenant_index SET member_id=member_id||'-x'"); });
    expect(await admits()).toBe(2);
  });
});

describe("review #530: the sign-in tenant list stays a live admission", () => {
  /** A write in the tenant's own SQL, as an application Reducer makes it (no projection unless flushed). */
  const tenantRun = (id: string, query: string, ...args: unknown[]) => runInDurableObject(tenantStub(id), (instance: StubTenantObject) => {
    (instance as unknown as { sql: { run(query: string, ...args: unknown[]): void } }).sql.run(query, ...args);
  });
  const tenantsOf = async (project: string, email: string) => (await login(project, email)).session.tenants as Array<Record<string, unknown>>;

  it("a role/permissions change written by an application Reducer (no membership_revision bump) shows on the next sign-in", async () => {
    (await import("../src/sessions")).clearAdmissionCache();
    const seeded = await seed({ a: ["sid"] });
    const tenant = seeded.tenants.a!;
    const account = seeded.members.sid!.accountId;
    expect((await tenantsOf(seeded.project, seeded.members.sid!.email))[0]).toMatchObject({ role: "admin", permissions: { e2e: true } });
    // What whagons5-client gonvex/members.ts transferTenantOwnership / update do: ctx.db.update("members", id, { role }).
    // The members trigger still projects the row to Control, with the same membership_revision.
    await tenantRun(tenant, "UPDATE members SET role='member',permissions='{}' WHERE account_id=$1", account);
    await tenantStub(tenant).flushMemberships();
    expect((await tenantsOf(seeded.project, seeded.members.sid!.email))[0]).toMatchObject({ role: "member", permissions: {} });
  });

  it("the same change in a tenant that is not the active one shows once the tenant projects it", async () => {
    (await import("../src/sessions")).clearAdmissionCache();
    const seeded = await seed({ a: ["sid"], b: ["sid"] });
    const email = seeded.members.sid!.email;
    const account = seeded.members.sid!.accountId;
    const roleIn = async (tenant: string) => (await tenantsOf(seeded.project, email)).find((t) => t.id === tenant);
    expect(await roleIn(seeded.tenants.b!)).toMatchObject({ role: "admin" });
    await roleIn(seeded.tenants.b!); // b is now served from the cache
    await tenantRun(seeded.tenants.b!, "UPDATE members SET role='member',permissions='{}' WHERE account_id=$1", account);
    await tenantStub(seeded.tenants.b!).flushMemberships();
    expect(await roleIn(seeded.tenants.b!)).toMatchObject({ role: "member", permissions: {} });
  });

  it("a revoked membership not yet projected to Control is neither listed nor chosen as the active tenant", async () => {
    (await import("../src/sessions")).clearAdmissionCache();
    const seeded = await seed({ a: ["sid"], b: ["sid"] });
    const email = seeded.members.sid!.email;
    const account = seeded.members.sid!.accountId;
    expect((await tenantsOf(seeded.project, email)).map((t) => t.id)).toEqual([seeded.tenants.a, seeded.tenants.b]);
    // Revoked in tenant A; the outbox push to Control has not happened yet (projection lag, or a failed push awaiting its retry alarm).
    await tenantRun(seeded.tenants.a!, "UPDATE members SET status='revoked',membership_revision=membership_revision+1 WHERE account_id=$1", account);
    const { session } = await login(seeded.project, email);
    expect((session.tenants as Array<Record<string, unknown>>).map((t) => t.id)).toEqual([seeded.tenants.b]);
    expect(session.activeTenantId).toBe(seeded.tenants.b);
  });

  it("a requested tenant served from the cache is admitted live before it becomes the active tenant", async () => {
    (await import("../src/sessions")).clearAdmissionCache();
    const seeded = await seed({ a: ["sid"], b: ["sid"] });
    const email = seeded.members.sid!.email;
    const account = seeded.members.sid!.accountId;
    await tenantsOf(seeded.project, email); // b cached
    await tenantRun(seeded.tenants.b!, "UPDATE members SET status='revoked',membership_revision=membership_revision+1 WHERE account_id=$1", account);
    // Revoke a too, unprojected: a is tried first (live, fails), b (cached) must be admitted live and fail as well.
    await tenantRun(seeded.tenants.a!, "UPDATE members SET status='revoked',membership_revision=membership_revision+1 WHERE account_id=$1", account);
    const { session } = await login(seeded.project, email);
    expect(session.tenants).toEqual([]);
    expect(session.activeTenantId).toBe("");
  });
});

describe("re-review #530: a Reducer write committed while the tenant's projection push is in flight", () => {
  it.each([
    ["a role change", "role='viewer',permissions='{}'", { role: "viewer", permissions: {} }],
    ["a revocation (status write, as whagons members.ts:1340)", "status='revoked'", null],
  ] as const)("%s still shows on the next sign-in (the outbox ack deletes it unprojected, so updated_at never moves)", async (_label, write, expected) => {
    ((await import("../src/sessions")) as { clearAdmissionCache?: () => void }).clearAdmissionCache?.();
    const seeded = await seed({ a: ["sid"], b: ["sid"] });
    const email = seeded.members.sid!.email;
    const account = seeded.members.sid!.accountId;
    const b = seeded.tenants.b!;
    const roleIn = async () => ((await login(seeded.project, email)).session.tenants as Array<Record<string, unknown>>).find((t) => t.id === b);
    expect(await roleIn()).toMatchObject({ role: "admin" });
    // Reducer write 1 in tenant b (no membership_revision bump), queued in b's projection outbox.
    await runInDurableObject(tenantStub(b), (instance: StubTenantObject) => {
      (instance as unknown as { sql: { run(q: string, ...a: unknown[]): void } }).sql.run("UPDATE members SET role='member' WHERE account_id=$1", account);
    });
    // b pushes it. While that RPC is in flight (Control has applied it, b has not processed the ack yet): a sign-in
    // admits b live under the new updated_at, then Reducer write 2 commits in b with the same revision.
    await runInDurableObject(tenantStub(b), async (instance: StubTenantObject) => {
      const self = instance as unknown as { env: { CONTROL: DurableObjectNamespace }; sql: { run(q: string, ...a: unknown[]): void }; flushMemberships(): Promise<void> };
      const real = self.env.CONTROL;
      self.env = { ...self.env, CONTROL: { getByName: (name: string) => {
        const stub = real.getByName(name) as unknown as { projectMemberships(...args: unknown[]): Promise<number> };
        return { projectMemberships: async (...args: unknown[]) => {
          const applied = await stub.projectMemberships(...args);
          expect(await roleIn()).toMatchObject({ role: "member" });
          self.sql.run(`UPDATE members SET ${write} WHERE account_id=$1`, account);
          return applied;
        } };
      } } as unknown as DurableObjectNamespace };
      try { await self.flushMemberships(); } finally { self.env = { ...self.env, CONTROL: real }; }
    });
    // Base admits every candidate live and shows write 2. With the cache, the directory row never changed again, so
    // the admission cached between the two writes ('member', active) is served until the 1 h TTL.
    await tenantStub(b).flushMemberships();
    if (expected) expect(await roleIn()).toMatchObject(expected);
    else expect(await roleIn()).toBeUndefined();
  });
});

describe("X17h admissions started during the provider's account check", () => {
  type Internals = { context(): Parameters<typeof import("../src/sessions").sessionResultFromDirectory>[0] };
  it("are used for the same account without new tenant calls; another account's or a failed one is not", async () => {
    const sessions = await import("../src/sessions");
    sessions.clearAdmissionCache();
    const seeded = await seed({ a: ["sid", "kim"], b: ["sid"] });
    const sid = seeded.members.sid!.accountId, kim = seeded.members.kim!.accountId;
    await runInDurableObject(control(), async (instance: ControlObject) => {
      const ctx = (instance as unknown as Internals).context();
      const prefetched = sessions.prefetchAdmissions(ctx, seeded.project, sid);
      expect([...prefetched.admissions.keys()].sort()).toEqual([seeded.tenants.a, seeded.tenants.b].sort());
      const calls = ctx.tenantCalls;
      const result = await sessions.sessionResultFromDirectory(ctx, seeded.project, { account: { id: sid } }, prefetched);
      expect((result.tenants as Array<{ id: string }>).map((t) => t.id).sort()).toEqual([seeded.tenants.a, seeded.tenants.b].sort());
      expect(ctx.tenantCalls).toBe(calls);
      // Another account's admissions are ignored: kim's sign-in admits live.
      sessions.clearAdmissionCache();
      const other = await sessions.sessionResultFromDirectory(ctx, seeded.project, { account: { id: kim } }, prefetched);
      expect((other.tenants as Array<{ id: string }>).map((t) => t.id)).toEqual([seeded.tenants.a]);
      expect(ctx.tenantCalls).toBe(calls + 1);
      // A failed prefetched admission is a failed admission: that tenant is skipped, the next becomes active.
      sessions.clearAdmissionCache();
      const failed = { ...prefetched, admissions: new Map([...prefetched.admissions].map(([id, e]) => [id, id === seeded.tenants.a ? { ...e, member: Promise.resolve(null) } : e])) };
      const after = await sessions.sessionResultFromDirectory(ctx, seeded.project, { account: { id: sid } }, failed);
      expect((after.tenants as Array<{ id: string }>).map((t) => t.id)).toEqual([seeded.tenants.b]);
      expect(after.activeTenantId).toBe(seeded.tenants.b);
    });
  });
});

describe("#537 review: an admission started during the account check is never cached under a newer row", () => {
  type Internals = { context(): Parameters<typeof import("../src/sessions").sessionResultFromDirectory>[0] };
  it("a projection that lands during the lookup makes the post-commit path admit live", async () => {
    const sessions = await import("../src/sessions");
    sessions.clearAdmissionCache();
    const seeded = await seed({ a: ["sid"], b: ["sid"] });
    const sid = seeded.members.sid!.accountId, email = seeded.members.sid!.email, b = seeded.tenants.b!;
    const prefetched = await runInDurableObject(control(), async (instance: ControlObject) => {
      const p = sessions.prefetchAdmissions((instance as unknown as Internals).context(), seeded.project, sid);
      await Promise.all([...p.admissions.values()].map((e) => e.member));
      return p;
    });
    // The tenant projects a role change while the lookup is in flight (a Reducer write, no revision bump).
    await runInDurableObject(tenantStub(b), (instance: StubTenantObject) => {
      (instance as unknown as { sql: { run(q: string, ...a: unknown[]): void } }).sql.run("UPDATE members SET role='member',permissions='{}' WHERE account_id=$1", sid);
    });
    await tenantStub(b).flushMemberships();
    await runInDurableObject(control(), (instance: ControlObject) => sessions.sessionResultFromDirectory((instance as unknown as Internals).context(), seeded.project, { account: { id: sid } }, prefetched));
    const { session } = await login(seeded.project, email); // b served from the cache
    expect((session.tenants as Array<Record<string, unknown>>).find((t) => t.id === b)).toMatchObject({ role: "member" });
  });

  it("prefetches only the first candidate and the rows the cache cannot serve", async () => {
    const sessions = await import("../src/sessions");
    sessions.clearAdmissionCache();
    const seeded = await seed({ a: ["sid"], b: ["sid"], c: ["sid"] });
    const sid = seeded.members.sid!.accountId;
    await login(seeded.project, seeded.members.sid!.email); // caches a, b and c
    await runInDurableObject(control(), async (instance: ControlObject) => {
      const ctx = (instance as unknown as Internals).context();
      const calls = ctx.tenantCalls;
      const p = sessions.prefetchAdmissions(ctx, seeded.project, sid, seeded.tenants.c!);
      expect([...p.admissions.keys()]).toEqual([seeded.tenants.c]);
      expect(ctx.tenantCalls).toBe(calls + 1);
      await Promise.all([...p.admissions.values()].map((e) => e.member));
    });
  });
});

describe("X17k a tenant auth right after the sign-in reuses its admission", () => {
  type Internals = { context(): Parameters<typeof import("../src/sessions").sessionResultFromDirectory>[0] };
  it("no second tenant call while the directory row is unchanged; a projected change or an old admission admits live", async () => {
    const sessions = await import("../src/sessions");
    const { authenticate } = await import("../src/auth");
    sessions.clearAdmissionCache();
    const seeded = await seed({ a: ["sid"] });
    const tenant = seeded.tenants.a!, account = seeded.members.sid!.accountId;
    const { session } = await login(seeded.project, seeded.members.sid!.email); // admits tenant a live
    const token = session.accessToken as string;
    await runInDurableObject(control(), async (instance: ControlObject) => {
      const ctx = (instance as unknown as Internals).context();
      const calls = ctx.tenantCalls;
      const auth = await authenticate(ctx, { id: "a1", token, project: seeded.project, tenant, connectionId: "c1" } as never);
      expect(auth.message.type).toBe("auth.result");
      expect(auth.connection.tenant?.member).toMatchObject({ role: "admin" });
      expect(ctx.tenantCalls).toBe(calls);
      expect(sessions.recentAdmission(ctx, seeded.project, tenant, account, 0)).toBeUndefined(); // older than the window
    });
    // A projected change (a Reducer role write): the next auth admits live and sees it.
    await runInDurableObject(tenantStub(tenant), (instance: StubTenantObject) => {
      (instance as unknown as { sql: { run(q: string, ...a: unknown[]): void } }).sql.run("UPDATE members SET role='member',permissions='{}' WHERE account_id=$1", account);
    });
    await tenantStub(tenant).flushMemberships();
    await runInDurableObject(control(), async (instance: ControlObject) => {
      const ctx = (instance as unknown as Internals).context();
      const calls = ctx.tenantCalls;
      const auth = await authenticate(ctx, { id: "a2", token, project: seeded.project, tenant, connectionId: "c2" } as never);
      expect(auth.connection.tenant?.member).toMatchObject({ role: "member" });
      expect(ctx.tenantCalls).toBe(calls + 1);
    });
  });
});

describe("X14 sign-in spans", () => {
  it("emit control.auth per sign-in only when span timing is on", async () => {
    const { fixtureSpans } = await import("../../kernel/delivery/spans");
    const seeded = await seed({ a: ["sid"] });
    fixtureSpans(false);
    const logged: unknown[][] = [];
    const log = console.log;
    console.log = (...args: unknown[]) => { logged.push(args); };
    try { await login(seeded.project, seeded.members.sid!.email); } finally { console.log = log; }
    expect(logged.filter((args) => String(args[0]).includes("control.auth"))).toEqual([]);
    (await import("../src/sessions")).clearAdmissionCache(); // X17f: this sign-in admits live again
    fixtureSpans(true);
    try {
      await login(seeded.project, seeded.members.sid!.email);
      const lines = fixtureSpans(false).filter((line) => line.name === "control.auth");
      expect(lines).toHaveLength(1);
      expect(lines[0]!.fields).toMatchObject({ path: "control.auth.passwordLogin", totalMs: expect.any(Number), admitMs: expect.any(Number), admits: 1 });
    } finally { fixtureSpans(false); }
  });
});

describe("membership projection (C.4 item 6)", () => {
  it("tenant objects push outbox rows; the upsert is revision-guarded", async () => {
    const seeded = await seed({ a: ["ann"] });
    const tenant = seeded.tenants.a!;
    const member = seeded.members.ann!;
    const index = () =>
      runInDurableObject(control(), (instance: ControlObject) =>
        instance.sql.get("SELECT status,tenant_membership_revision AS revision FROM account_tenant_index WHERE account_id=$1 AND tenant_id=$2", member.accountId, tenant),
      );
    await tenantStub(tenant).setMemberStatus(member.memberIds.a!, "suspended");
    await tenantStub(tenant).flushMemberships();
    expect(await index()).toEqual({ status: "suspended", revision: 2 });
    expect(await tenantStub(tenant).outboxSize()).toBe(0);
    // A late, older revision does not win.
    await control().projectMemberships(seeded.project, tenant, [{ accountId: member.accountId, memberId: member.memberIds.a!, status: "active", membershipRevision: 1 }]);
    expect(await index()).toEqual({ status: "suspended", revision: 2 });
    // The suspended member is not admitted and the directory no longer lists the tenant.
    const { client, session } = await login(seeded.project, member.email);
    expect(session.tenants).toEqual([]);
    await client.auth({ project: seeded.project, token: session.accessToken, controlOnly: true });
    const tenants = await client.call("query.call", "control.tenants.mine");
    expect(tenants.result).toEqual([]);
  });
});

describe("service principals (C.1 rows 61-62)", () => {
  it("authenticates, delegates a member session, and revokes it", async () => {
    const seeded = await seed({ a: ["sam"] }, { projectId: SERVICE_PROJECT });
    const service = await Client.open();
    expect(await service.auth({ project: seeded.project, tenant: "nope", token: SERVICE_TOKEN })).toMatchObject({ type: "auth.error", error: "tenant is not available" });
    expect(await service.auth({ project: "other", tenant: seeded.tenants.a, token: SERVICE_TOKEN })).toMatchObject({
      type: "auth.error",
      error: "service credential is invalid or not permitted for this project",
    });
    const authed = await service.auth({ project: seeded.project, tenant: seeded.tenants.a, token: SERVICE_TOKEN });
    expect(authed).toMatchObject({ type: "auth.result", result: { servicePrincipal: "gateway", functions: ["keys.check"], maxDelegationSeconds: 600, accountId: "" } });
    const sam = seeded.members.sam!;
    const delegate = (args: unknown) => service.call("reducer.call", "control.servicePrincipals.delegate", args);
    expect((await delegate({ accountId: sam.accountId, memberId: "member_other", reason: "api" })).error).toBe("target is not an active tenant member");
    expect((await delegate({ accountId: sam.accountId, memberId: sam.memberIds.a, reason: "api", expiresInSeconds: 601 })).error).toBe(
      "invalid arguments: expiresInSeconds must be between 30 and 600",
    );
    expect((await delegate({ accountId: sam.accountId, memberId: sam.memberIds.a, reason: "x".repeat(201) })).error).toBe("invalid arguments: reason exceeds 200 bytes");
    expect((await delegate({ accountId: sam.accountId, memberId: sam.memberIds.a, reason: "api", actor: { kind: "API key", name: "k" } })).error).toBe(
      "invalid arguments: actor.kind must be 1-32 characters of [a-z0-9_-]",
    );
    const granted = await delegate({ accountId: sam.accountId, memberId: sam.memberIds.a, reason: "api", expiresInSeconds: 60, actor: { kind: "api_key", name: "Key one", reference: "k1" } });
    expect(granted.type).toBe("reducer.result");
    const grant = granted.result as { id: string; token: string; expiresInSeconds: number };
    expect(grant.id).toMatch(/^svcdel_[0-9a-f]{32}$/);
    expect(grant.token).toMatch(/^gvx_imp_/);
    expect(grant.expiresInSeconds).toBe(60);
    expect((await service.call("query.call", "control.tenants.mine")).error).toBe("service principals cannot call Control Plane Queries");
    expect((await service.call("action.call", "control.auth.refreshSession", {})).error).toBe("service principals cannot call Control Plane Actions");
    const member = await Client.open();
    const redeemed = await member.auth({ project: seeded.project, tenant: seeded.tenants.a, token: grant.token });
    expect(redeemed).toMatchObject({ type: "auth.result", result: { accountId: sam.accountId, impersonationId: grant.id, impersonatorId: "service:gateway" } });
    expect((await member.call("query.call", "control.accounts.me")).result).toMatchObject({ id: sam.accountId });
    expect((await service.call("reducer.call", "control.servicePrincipals.revokeDelegation", { id: grant.id })).result).toEqual({ updated: true });
    expect((await service.call("reducer.call", "control.servicePrincipals.revokeDelegation", { id: grant.id })).result).toEqual({ updated: false });
    expect((await service.call("reducer.call", "control.servicePrincipals.revokeDelegation", { id: grant.id, x: 1 })).error).toBe("invalid arguments: id is required");
    // The revoked delegation drops at the next revalidation round.
    const expired = await member.next((f) => f.type === "auth.error" && f.id === "session-expired");
    expect(expired).toMatchObject({ code: "transient", error: "authentication expired or was revoked" });
  });
});

describe("socket owner timers", () => {
  it("revalidates sessions and drops a revoked one (C.3.8 item 10)", async () => {
    const seeded = await seed({ a: ["rae"] });
    const { client, session } = await login(seeded.project, seeded.members.rae!.email);
    await client.auth({ project: seeded.project, token: session.accessToken, controlOnly: true });
    const other = await login(seeded.project, seeded.members.rae!.email);
    await other.client.auth({ project: seeded.project, token: other.session.accessToken, controlOnly: true });
    expect((await other.client.call("reducer.call", "control.auth.logout", { refreshToken: "x", all: true })).result).toEqual({ updated: true });
    const expired = await client.next((f) => f.type === "auth.error" && f.id === "session-expired");
    expect(expired.error).toBe("authentication expired or was revoked");
    expect((await client.call("query.call", "control.accounts.me")).error).toBe("authentication is required");
  });

  it("closes a socket that never authenticates (C.5 auth deadline)", async () => {
    const client = await Client.open();
    await client.next((f) => f.type === "session.ready");
    await client.auth({ project: (await seed({})).project, controlOnly: true });
    expect(await client.waitClosed(4000)).toEqual({ code: 1008, reason: "authentication deadline exceeded" });
  });
});

describe("idempotency receipts expire after 24 h (0012 R9)", () => {
  it("replays within 24 h, runs again after, and the alarm prunes", async () => {
    const seeded = await seed({ a: ["ivy"] });
    const { client } = await login(seeded.project, seeded.members.ivy!.email);
    const first = await client.call("action.call", "control.auth.passwordLogin", { email: seeded.members.ivy!.email, password: PASSWORD }, "fixed-key");
    const replay = await client.call("action.call", "control.auth.passwordLogin", { email: seeded.members.ivy!.email, password: "wrong-password-1" }, "fixed-key");
    expect((replay.result as { accessToken: string }).accessToken).toBe((first.result as { accessToken: string }).accessToken);
    await runInDurableObject(control(), (instance: ControlObject) =>
      instance.sql.run("UPDATE gonvex_control_idempotency SET created_at=created_at-86400001 WHERE idempotency_key='fixed-key'"),
    );
    const expired = await client.call("action.call", "control.auth.passwordLogin", { email: seeded.members.ivy!.email, password: "wrong-password-1" }, "fixed-key");
    expect(expired.error).toBe("invalid arguments: invalid email or password");
    await runInDurableObject(control(), async (instance: ControlObject, state) => {
      instance.sql.run("INSERT INTO gonvex_control_idempotency(project_id,subject_id,idempotency_key,kind,path,created_at) VALUES('p','s','old','action','x',1)");
      // X17e: notice alarms of earlier tests may have pruned already; the next prune is due now.
      state.storage.kv.delete("k19/prune-due");
      await instance.alarm();
      expect(instance.sql.value("SELECT count(*) FROM gonvex_control_idempotency WHERE idempotency_key='old'")).toBe(0);
    });
  });
});

describe("rows read and written per call", () => {
  it("records the cost of sign-in and tenant listing", async () => {
    const seeded = await seed({ a: ["kai"], b: ["kai"], c: ["kai"] });
    const kai = seeded.members.kai!;
    const { client, session } = await login(seeded.project, kai.email);
    const loginCost = await runInDurableObject(control(), (instance: ControlObject) => instance.lastCost);
    const refresh = await client.call("action.call", "control.auth.refreshSession", { refreshToken: session.refreshToken });
    expect(refresh.type).toBe("action.result");
    const refreshCost = await runInDurableObject(control(), (instance: ControlObject) => instance.lastCost);
    await client.auth({ project: seeded.project, token: session.accessToken, controlOnly: true });
    const mine = await client.call("query.call", "control.tenants.mine");
    expect((mine.result as unknown[]).length).toBe(3);
    const mineCost = await runInDurableObject(control(), (instance: ControlObject) => instance.lastCost);
    console.log(`costs: passwordLogin ${JSON.stringify(loginCost)}, refreshSession ${JSON.stringify(refreshCost)}, tenants.mine (3 tenants) ${JSON.stringify(mineCost)}`);
    expect(loginCost.tenantCalls).toBe(3); // one admission RPC per directory tenant (0012 R15)
    expect(mineCost.tenantCalls).toBe(3);
    expect(loginCost.rowsWritten).toBeGreaterThan(0);
  });
});

describe("router", () => {
  it("serves health, refuses seeding without the admin key, and forwards /auth", async () => {
    expect((await worker("/healthz")).status).toBe(200);
    expect((await worker("/dev/projects", { method: "POST", body: "{}" })).status).toBe(403);
    const config = await worker("/auth/config?project=nope");
    expect(config.status).toBe(404);
    expect(config.headers.get("access-control-allow-origin")).toBe("*");
    void dev;
    void unique;
  });
});

describe("X17e: Control notifications leave from Control's alarm (#529 review)", () => {
  type Internals = {
    notify(projectId: string): void;
    outbox: Map<string, { projects: Map<string, string>; attempts: number; dueAt: number; binding: string; name: string }>;
    noticeFailed(key: string, pending: unknown, projectId: string, kind: "control" | "presence", error: unknown): void;
    watchersFor(projectId: string): Map<string, { binding: string; name: string }>;
  };
  type Owner = { fixtureNotices(fail?: number): Promise<string[]> };
  const owners = env.CONTROL_SOCKETS as unknown as DurableObjectNamespace;
  async function setup() {
    const stub = env.CONTROL.getByName(unique("x17e-control")) as DurableObjectStub<ControlObject>;
    const id = owners.idFromName(unique("x17e-owner"));
    const owner = owners.get(id) as unknown as Owner;
    const project = unique("x17e-project");
    await stub.watch(project, "CONTROL_SOCKETS", id.toString());
    return { stub, owner, project, key: `CONTROL_SOCKETS:${id.toString()}` };
  }
  async function until<T>(read: () => Promise<T>, done: (value: T) => boolean, ms = 4000): Promise<T> {
    const end = Date.now() + ms;
    for (;;) {
      const value = await read();
      if (done(value) || Date.now() > end) return value;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }

  it("a write's notification is queued, coalesced per watcher and project, and sent by the alarm", async () => {
    const { stub, owner, project } = await setup();
    await runInDurableObject(stub, async (instance: ControlObject, state) => {
      const internals = instance as unknown as Internals;
      internals.notify(project);
      internals.notify(project);
      internals.notify(project);
      // Nothing is sent in place: one pending notice, and the alarm is armed for now.
      expect([...internals.outbox.values()].map((pending) => [...pending.projects.entries()])).toEqual([[[project, "control"]]]);
      expect((await state.storage.getAlarm())!).toBeLessThanOrEqual(Date.now());
    });
    expect(await until(() => owner.fixtureNotices(), (log) => log.length > 0)).toEqual([project]);
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(await owner.fixtureNotices()).toEqual([project]);
    await runInDurableObject(stub, (instance: ControlObject) => { expect((instance as unknown as Internals).outbox.size).toBe(0); });
  });

  it("a failed notification is retried from the alarm and the watcher stays registered", async () => {
    const { stub, owner, project, key } = await setup();
    await owner.fixtureNotices(1);
    await runInDurableObject(stub, (instance: ControlObject) => { (instance as unknown as Internals).notify(project); });
    expect(await until(() => owner.fixtureNotices(), (log) => log.length >= 2)).toEqual([`fail:${project}`, project]);
    await runInDurableObject(stub, (instance: ControlObject) => {
      const internals = instance as unknown as Internals;
      expect(internals.watchersFor(project).has(key)).toBe(true);
      expect(internals.outbox.size).toBe(0);
    });
  });

  it("backs off between retries and unregisters the watcher only after NOTICE_ATTEMPTS failures in a row", async () => {
    const { stub, project, key } = await setup();
    await runInDurableObject(stub, (instance: ControlObject) => {
      const internals = instance as unknown as Internals;
      const pending = (attempts: number) => ({ binding: "CONTROL_SOCKETS", name: key.slice("CONTROL_SOCKETS:".length), projects: new Map([[project, "control"]]), attempts, dueAt: 0 });
      const before = Date.now();
      internals.noticeFailed(key, pending(0), project, "control", new Error("transient"));
      const retry = internals.outbox.get(key)!;
      expect(retry.attempts).toBe(1);
      expect(retry.dueAt).toBeGreaterThanOrEqual(before + 250);
      internals.outbox.delete(key);
      internals.noticeFailed(key, pending(2), project, "control", new Error("transient"));
      expect(internals.outbox.get(key)!.dueAt).toBeGreaterThanOrEqual(before + 250 * 16);
      expect(internals.watchersFor(project).has(key)).toBe(true);
      internals.outbox.delete(key);
      // Presence failures are counted apart and never unregister the watcher (#532 review).
      internals.noticeFailed(key, { ...pending(0), presenceAttempts: 5 }, project, "presence", new Error("no presenceChanged"));
      expect(internals.watchersFor(project).has(key)).toBe(true);
      internals.outbox.delete(key);
      internals.noticeFailed(key, pending(5), project, "control", new Error("gone"));
      expect(internals.outbox.has(key)).toBe(false);
      expect(internals.watchersFor(project).has(key)).toBe(false);
    });
  });

  it("an alarm armed only for notices does not prune early", async () => {
    const { stub, owner, project } = await setup();
    await runInDurableObject(stub, (instance: ControlObject, state) => {
      state.storage.kv.put("k19/prune-due", Date.now() + 3_600_000);
      instance.sql.run("INSERT INTO gonvex_control_idempotency(project_id,subject_id,idempotency_key,kind,path,created_at) VALUES('p','s','x17e-old','action','x',1)");
      (instance as unknown as Internals).notify(project);
    });
    expect(await until(() => owner.fixtureNotices(), (log) => log.length > 0)).toEqual([project]);
    await runInDurableObject(stub, async (instance: ControlObject, state) => {
      expect(instance.sql.value("SELECT count(*) FROM gonvex_control_idempotency WHERE idempotency_key='x17e-old'")).toBe(1);
      // The next alarm is the hourly prune again.
      expect((await state.storage.getAlarm())!).toBeGreaterThan(Date.now() + 3_000_000);
    });
  });
});

describe("review #532: one slow watcher does not hold back every other watcher's notices", () => {
  it("a second write's notice reaches a healthy watcher while the previous batch's send to a slow watcher is still open", async () => {
    type Owner = { fixtureNotices(fail?: number): Promise<string[]>; fixtureHoldNotice(ms: number): Promise<void> };
    const owners = env.CONTROL_SOCKETS as unknown as DurableObjectNamespace;
    const stub = env.CONTROL.getByName(unique("r532-control")) as DurableObjectStub<ControlObject>;
    const project = unique("r532-project");
    const slowId = owners.idFromName(unique("r532-slow")), fastId = owners.idFromName(unique("r532-fast"));
    const slow = owners.get(slowId) as unknown as Owner, fast = owners.get(fastId) as unknown as Owner;
    await stub.watch(project, "CONTROL_SOCKETS", slowId.toString());
    await stub.watch(project, "CONTROL_SOCKETS", fastId.toString());
    await slow.fixtureHoldNotice(3000);
    const notify = () => runInDurableObject(stub, (instance: ControlObject) => { (instance as unknown as { notify(p: string): void }).notify(project); });
    const until = async (read: () => Promise<string[]>, n: number, ms: number) => {
      const end = Date.now() + ms;
      for (;;) { const log = await read(); if (log.length >= n || Date.now() > end) return log; await new Promise((r) => setTimeout(r, 25)); }
    };
    await notify();
    expect(await until(() => fast.fixtureNotices(), 1, 2000)).toEqual([project]);
    // The slow watcher is still answering the first notice (3 s). A new write notifies again.
    const second = Date.now();
    await notify();
    expect(await until(() => fast.fixtureNotices(), 2, 1000)).toEqual([project, project]);
    expect(Date.now() - second).toBeLessThan(1000);
  });
});

describe("review #532 (e80f28e6): a notice retry never postpones an alarm that is already armed earlier", () => {
  it("noticeFailed's backoff alarm does not move the prune / the operator's socket tick later", async () => {
    type Internals = { noticeFailed(key: string, pending: unknown, projectId: string, kind: "control" | "presence", error: unknown): void };
    const owners = env.CONTROL_SOCKETS as unknown as DurableObjectNamespace;
    const stub = env.CONTROL.getByName(unique("r532b-control")) as DurableObjectStub<ControlObject>;
    const id = owners.idFromName(unique("r532b-owner"));
    const project = unique("r532b-project");
    await stub.watch(project, "CONTROL_SOCKETS", id.toString());
    await runInDurableObject(stub, async (instance: ControlObject, state) => {
      // An earlier duty is armed: here the prune in 2 s; on the operator Control, a logs socket tick in 500 ms.
      const due = Date.now() + 2_000;
      state.storage.kv.put("k19/prune-due", due);
      await instance.armAlarm();
      expect(await state.storage.getAlarm()).toBe(due);
      // A send from the last alarm fails for the 3rd time in a row: its retry is due in 250 * 4^2 = 4 s.
      const pending = { binding: "CONTROL_SOCKETS", name: id.toString(), projects: new Map([[project, "control"]]), attempts: 2, dueAt: 0 };
      (instance as unknown as Internals).noticeFailed(`CONTROL_SOCKETS:${id.toString()}`, pending, project, "control", new Error("transient"));
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(await state.storage.getAlarm()).toBeLessThanOrEqual(due);
    });
  });
});

describe("#540 review: the reuse window bounds the tenant read, not the cache write", () => {
  type Internals = { context(): Parameters<typeof import("../src/sessions").sessionResultFromDirectory>[0] };
  it("a prefetched admission whose tenant read is older than AUTH_REUSE_MS is not reused", async () => {
    const sessions = await import("../src/sessions");
    const { authenticate } = await import("../src/auth");
    const seeded = await seed({ a: ["sid"] });
    const tenant = seeded.tenants.a!, account = seeded.members.sid!.accountId;
    const { session } = await login(seeded.project, seeded.members.sid!.email);
    const token = session.accessToken as string;
    await runInDurableObject(control(), async (instance: ControlObject) => {
      const ctx = (instance as unknown as Internals).context();
      sessions.clearAdmissionCache();
      // X17h: the admission starts while accounts:lookup is in flight (up to 8 s per attempt, external-auth.ts).
      const prefetched = sessions.prefetchAdmissions(ctx, seeded.project, account, tenant);
      await prefetched.admissions.get(tenant)!.member; // the tenant read is done now
      await new Promise((resolve) => setTimeout(resolve, sessions.AUTH_REUSE_MS + 500)); // a slow accounts:lookup
      await sessions.sessionResultFromDirectory(ctx, seeded.project, { account: { id: account }, activeTenantId: tenant }, prefetched);
      const calls = ctx.tenantCalls;
      await authenticate(ctx, { id: "r1", token, project: seeded.project, tenant, connectionId: "r1" } as never);
      expect(ctx.tenantCalls).toBe(calls + 1); // the tenant read is > AUTH_REUSE_MS old: admit live
    });
  }, 20_000);
});

describe("#540 x #539 review: a tenant that just refused the member is not overridden by the reuse", () => {
  type Internals = { context(): Parameters<typeof import("../src/sessions").sessionResultFromDirectory>[0] };
  it("the gateway's lease fallback (tenant admit returned null) gets Control's normal error", async () => {
    const sessions = await import("../src/sessions");
    const { authenticate } = await import("../src/auth");
    sessions.clearAdmissionCache();
    const seeded = await seed({ a: ["sid"] });
    const tenant = seeded.tenants.a!, account = seeded.members.sid!.accountId;
    const { session } = await login(seeded.project, seeded.members.sid!.email); // admits tenant a live
    const token = session.accessToken as string;
    // The member is removed in the tenant; its projection has not reached Control yet (normal outbox lag).
    await runInDurableObject(tenantStub(tenant), (instance: StubTenantObject) => {
      (instance as unknown as { sql: { run(q: string, ...a: unknown[]): void } }).sql.run("UPDATE members SET status='removed' WHERE account_id=$1", account);
    });
    // #539's lease path: the gateway's direct tenant admit refuses the member, so it falls back to Control.
    expect(await tenantStub(tenant).admit(account)).toBeNull();
    await runInDurableObject(control(), async (instance: ControlObject) => {
      const ctx = (instance as unknown as Internals).context();
      // Without the flag the reuse window applies (the residual X17k documents: at most AUTH_REUSE_MS of a refusal not yet projected).
      const reused = await authenticate(ctx, { id: "f0", token, project: seeded.project, tenant, connectionId: "f0" } as never);
      expect(reused.message.type).toBe("auth.result");
      // #539's fallback passes `liveOnly` (gateway.ts -> SessionControlObject.sessionAuthenticate -> AuthRequest.liveOnly).
      const auth = await authenticate(ctx, { id: "f1", token, project: seeded.project, tenant, connectionId: "f1", liveOnly: true } as never);
      expect(auth.message.type).toBe("auth.error"); // #539: "falls back to Control, which returns its normal error"
    });
  });
});


describe("#540 re-review: a live refusal Control itself saw ends the reuse", () => {
  type Internals = { context(): Parameters<typeof import("../src/sessions").sessionResultFromDirectory>[0] };
  it("after a liveOnly auth.error, the next auth without the flag (another gateway, or the lease already dropped) is refused too", async () => {
    const sessions = await import("../src/sessions");
    const { authenticate } = await import("../src/auth");
    sessions.clearAdmissionCache();
    const seeded = await seed({ a: ["sid"] });
    const tenant = seeded.tenants.a!, account = seeded.members.sid!.accountId;
    const { session } = await login(seeded.project, seeded.members.sid!.email); // admits tenant a live
    const token = session.accessToken as string;
    await runInDurableObject(tenantStub(tenant), (instance: StubTenantObject) => {
      (instance as unknown as { sql: { run(q: string, ...a: unknown[]): void } }).sql.run("UPDATE members SET status='removed' WHERE account_id=$1", account);
    });
    await runInDurableObject(control(), async (instance: ControlObject) => {
      const ctx = (instance as unknown as Internals).context();
      // #539's fallback: the gateway's leased admit was refused, so Control admits live and refuses too.
      const live = await authenticate(ctx, { id: "g1", token, project: seeded.project, tenant, connectionId: "g1", liveOnly: true } as never);
      expect(live.message.type).toBe("auth.error");
      // The gateway dropped its lease, so its next socket (or any other gateway's) calls without liveOnly.
      // Control has just seen the tenant refuse this member; the sign-in's older admission must not grant entry now.
      const next = await authenticate(ctx, { id: "g2", token, project: seeded.project, tenant, connectionId: "g2" } as never);
      expect(next.message.type).toBe("auth.error");
    });
  });
});

describe("tenant sign-in after membership suspension", () => {
  it("rejects both prior and suspended logins after restoration, including rotations, only in the affected tenant", async () => {
    const { project, members, tenants } = await seed({ a: ["sam"], b: ["sam"] });
    const sam = members.sam!;
    const a = tenantStub(tenants.a!);
    const clients: Client[] = [];
    const signIn = async () => {
      const result = await login(project, sam.email);
      clients.push(result.client);
      return result;
    };
    const enter = async (session: Record<string, unknown>, tenant: string) => {
      const client = await Client.open();
      clients.push(client);
      return (await client.auth({ project, token: session.accessToken, tenant })).type;
    };
    try {
      const before = await signIn();
      expect(await enter(before.session, tenants.a!)).toBe("auth.result");
      await a.setMemberStatus(sam.memberIds.a!, "disabled");
      await a.flushMemberships();
      const during = await signIn();
      expect(await enter(during.session, tenants.a!)).toBe("auth.error");
      await a.setMemberStatus(sam.memberIds.a!, "active");
      await a.flushMemberships();
      const fresh = await signIn();
      expect(await enter(fresh.session, tenants.a!)).toBe("auth.result");
      for (const { client, session } of [before, during]) {
        expect(await enter(session, tenants.a!)).toBe("auth.error");
        expect(await enter(session, tenants.b!)).toBe("auth.result");
        const reply = await client.call("action.call", "control.auth.refreshSession", { refreshToken: session.refreshToken });
        expect(reply.type).toBe("action.result");
        const rotated = reply.result as Record<string, unknown>;
        expect(rotated.tenants).toMatchObject([{ id: tenants.b }]);
        expect(await enter(rotated, tenants.a!)).toBe("auth.error");
        expect(await enter(rotated, tenants.b!)).toBe("auth.result");
      }
    } finally {
      for (const client of clients) client.close();
    }
  });
});
