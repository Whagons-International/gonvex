#!/usr/bin/env node
// Releases framework code and app code onto an EXISTING Cloudflare development stack (deploy.mjs `deployAssembly`
// creates one). It keeps the stack's Durable Object namespaces, bindings, vars, secrets, limits, stack options
// (jurisdiction, backups, builder residency) and its published app catalog. Run it under the approved credential
// wrapper; it never prints credential values. See docs/cloudflare/releasing-a-stack.md.
//
//   node cloudflare/kernel/assembly/release-stack.mjs <stack.json> <command> [key=value ...]
//
// Commands (each writes its evidence into the stack's stateDir):
//   capture      Live Workers (settings, deployments), Durable Object namespaces, Container images, topology, tenants.
//   catalog      Rebuilds the live app catalog (releases.js, action-releases.js) from the stack's releases bucket.
//   plan         Bundles every Worker (wrangler --dry-run) and lists each difference from what is live. Read-only.
//   deploy       Deploys the source checkout's Workers with the rebuilt catalog, then verifies. Refuses when the
//                catalog changed since capture. [maintenance=on|off] [only=kernel,runtime,...] [expect=unchanged]
//   verify       Compares the live stack with the capture (bindings, vars, limits, jurisdiction, namespaces, catalog).
//   maintenance  on|off: redeploys only the kernel with GONVEX_MAINTENANCE written explicitly. Clients get 503
//                while it is on; /dev/* and the builder's /_gonvex/k19/* still answer, so `app` can run.
//   app          manifest=<gonvex/_generated/manifest.json> hash=<module hash> [project=<id>] [check]: publishes
//                app code through /dev/sync and the stack's resident builder. It gives the builder a 2-hour
//                Workers-Scripts token for this one publication and deletes the token afterwards. `check` validates
//                and stops before /dev/sync. Capture again afterwards: deploy refuses a stale catalog.
//
// Inputs:
//   <stack.json>  { name, url, accountId, projectId, source, stack: {jurisdiction, backups, builderResidency},
//                   images: {sandbox, builder}, stateDir }  (no secrets)
//   source-dir=   The framework checkout to release (default: this repository). Its HEAD must be stack.source
//                 and its tracked files clean. Workers are labelled GONVEX_RUNTIME_VERSION=<source>.
//   Cloudflare    $WHAGONS_CREDENTIAL_FILE {accountId, apiToken}, or CLOUDFLARE_ACCOUNT_ID / CLOUDFLARE_API_TOKEN.
//   Admin key     admin-key-file=<file> (JSON {adminKey} / {GONVEX_ADMIN_KEY}, or the bare key), or $GONVEX_ADMIN_KEY.
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';

process.umask(0o077);
const here = dirname(fileURLToPath(import.meta.url));
export const KINDS = ['kernel', 'runtime', 'actions', 'sandbox', 'builder'];
/** Deploy order: callees before callers, the kernel (clients' entry) last. */
export const DEPLOY_ORDER = ['sandbox', 'builder', 'actions', 'runtime', 'kernel'];
/** Vars every release writes itself: the source label and the maintenance flag. */
const DERIVED = new Set(['GONVEX_RUNTIME_VERSION', 'GONVEX_MAINTENANCE']);
/** Vars that come from the stack options (deploy.mjs applyStack): the config's value is the truth. */
const STACK_VARS = new Set(['GONVEX_STACK_NAME', 'GONVEX_STACK_OPTIONS', 'GONVEX_JURISDICTION', 'GONVEX_BACKUP_PREFIX', 'GONVEX_BUILDER_RESIDENCY']);
/** Permissions of the per-publication builder token: it only redeploys <stack>-runtime and <stack>-actions. */
export const BUILDER_TOKEN_PERMISSIONS = ['Workers Scripts Write', 'Account Settings Read'];
export const BUILDER_TOKEN_HOURS = 2;

export const scriptName = (name, kind) => (kind === 'kernel' ? name : `${name}-${kind}`);
export const plainVars = (bindings) => Object.fromEntries(bindings.filter((b) => b.type === 'plain_text').map((b) => [b.name, b.text]));
const sorted = (o) => Object.fromEntries(Object.entries(o ?? {}).sort(([a], [b]) => a.localeCompare(b)));
const same = (a, b) => JSON.stringify(sorted(a)) === JSON.stringify(sorted(b));

export function parseArgs(argv) {
  const [config, command, ...rest] = argv;
  const options = {}, flags = [];
  for (const a of rest) { const i = a.indexOf('='); if (i > 0) options[a.slice(0, i)] = a.slice(i + 1); else flags.push(a); }
  return { config, command, options, flags };
}

export function validateStackConfig(cfg) {
  for (const k of ['name', 'url', 'accountId', 'source', 'stateDir']) assert.ok(typeof cfg[k] === 'string' && cfg[k] !== '', `stack config needs ${k}`);
  assert.match(cfg.source, /^[0-9a-f]{40}$/, 'source must be a full commit SHA');
  assert.match(cfg.url, /^https:\/\/[^/]+$/, 'url must be a bare https origin');
  for (const [kind, image] of Object.entries(cfg.images ?? {})) {
    assert.ok(['sandbox', 'builder'].includes(kind), `images.${kind}: only sandbox and builder run Containers`);
    assert.match(image, /@sha256:[0-9a-f]{64}$/, `images.${kind} must be pinned by digest`);
  }
  return cfg;
}

/**
 * Merges what is live into a source config. Live plain vars win (operator settings such as GONVEX_PRESENCE survive
 * a release), except the stack-option vars, which come from the stack config, and the label and maintenance flag,
 * which every release writes. Live limits win, except the tenant runtime's pinned cpu_ms.
 */
export function releaseConfig(kind, config, live, { source, maintenance, catalogDir }) {
  const kept = Object.fromEntries(Object.entries(plainVars(live.bindings)).filter(([n]) => !DERIVED.has(n) && !STACK_VARS.has(n)));
  config.vars = { ...config.vars, ...kept, GONVEX_RUNTIME_VERSION: source };
  if (live.limits) config.limits = structuredClone(live.limits);
  if (kind === 'runtime') {
    config.limits = { ...(config.limits ?? {}), cpu_ms: 30000 };
    if (catalogDir) config.alias['gonvex:releases'] = join(catalogDir, 'releases.js');
  }
  if (kind === 'actions' && catalogDir) config.alias['gonvex:action-releases'] = join(catalogDir, 'action-releases.js');
  if (kind === 'kernel') {
    // A busy Control otherwise keeps running the previous code ("does not implement the method").
    config.durable_objects.code_update_strategy = { mode: 'immediate' };
    // Written every time: `--keep-vars` would otherwise keep whatever value was last deployed.
    config.vars.GONVEX_MAINTENANCE = maintenance ? '1' : '0';
  }
  assert.ok(!Object.keys(config.vars).some((n) => n.startsWith('GONVEX_DEV_TRANSFER_')), 'transfer settings are secrets, never vars');
  return config;
}

/** Every difference between the config a release would deploy and the live Worker. */
export function workerChanges(kind, config, live, liveImage) {
  const changes = [], liveVars = plainVars(live.bindings);
  for (const [n, v] of Object.entries(config.vars)) if (liveVars[n] !== String(v)) changes.push({ kind, what: 'var', name: n, live: liveVars[n] ?? null, next: String(v) });
  if (!same(config.limits ?? null, live.limits ?? null)) changes.push({ kind, what: 'limits', live: live.limits ?? null, next: config.limits ?? null });
  for (const container of config.containers ?? []) if (container.image !== liveImage) changes.push({ kind, what: 'image', live: liveImage ?? null, next: container.image });
  const liveBuckets = Object.fromEntries(live.bindings.filter((b) => b.type === 'r2_bucket').map((b) => [b.name, `${b.bucket_name}${b.jurisdiction ? `@${b.jurisdiction}` : ''}`]));
  const nextBuckets = Object.fromEntries((config.r2_buckets ?? []).map((b) => [b.binding, `${b.bucket_name}${b.jurisdiction ? `@${b.jurisdiction}` : ''}`]));
  if (!same(liveBuckets, nextBuckets)) changes.push({ kind, what: 'r2', live: liveBuckets, next: nextBuckets });
  return changes;
}

async function main() {
  const { config: configPath, command, options, flags } = parseArgs(process.argv.slice(2));
  assert.ok(configPath && ['capture', 'catalog', 'plan', 'deploy', 'verify', 'maintenance', 'app'].includes(command),
    'usage: release-stack.mjs <stack.json> <capture|catalog|plan|deploy|verify|maintenance on|off|app> [key=value ...]');
  const cfg = validateStackConfig(JSON.parse(await readFile(configPath, 'utf8')));
  const src = resolve(options['source-dir'] ?? join(here, '../../..'));
  const git = (...a) => execFileSync('git', a, { cwd: src, encoding: 'utf8' }).trim();
  assert.equal(git('rev-parse', 'HEAD'), cfg.source, `source-dir ${src} is not at ${cfg.source}`);
  assert.equal(git('status', '--porcelain', '--untracked-files=no'), '', `source-dir ${src} has tracked changes`);
  const deployModule = join(src, 'cloudflare/kernel/assembly/deploy.mjs');
  const { servingConfigs, cloudflareCredentials, accountApi, deployConfig, stackOptions, developmentName, r2Headers } = await import(deployModule);
  developmentName(cfg.name);
  const stack = stackOptions(cfg.stack ?? {}), name = cfg.name, url = cfg.url, script = (k) => scriptName(name, k);
  const dir = resolve(cfg.stateDir); await mkdir(dir, { recursive: true, mode: 0o700 });
  const c = await cloudflareCredentials(); assert.equal(c.accountId, cfg.accountId, 'Cloudflare credential is for another account');
  const api = accountApi(c);
  const json = async (p) => JSON.parse(await readFile(p, 'utf8'));
  const save = (p, x) => writeFile(p, JSON.stringify(x, null, 2), { mode: 0o600 });
  const out = (x) => console.log(JSON.stringify(x));

  let adminKey = process.env.GONVEX_ADMIN_KEY ?? '';
  if (options['admin-key-file']) {
    const text = (await readFile(options['admin-key-file'], 'utf8')).trim();
    let parsed = null; try { parsed = JSON.parse(text); } catch { /* bare key */ }
    adminKey = parsed === null ? text : (parsed.adminKey ?? parsed.GONVEX_ADMIN_KEY ?? '');
  }
  const remote = async (path, init = {}) => {
    assert.ok(adminKey, 'admin key required (admin-key-file= or $GONVEX_ADMIN_KEY)');
    const r = await fetch(url + path, { ...init, headers: { authorization: 'Bearer ' + adminKey, ...(init.headers ?? {}) }, signal: AbortSignal.timeout(60000) });
    assert.equal(r.status, 200, `remote ${path.split('?')[0]} answered ${r.status}`);
    return r.json();
  };

  async function capture() {
    const workers = [];
    for (const kind of KINDS) workers.push({ kind, script: script(kind), settings: await api(`/workers/scripts/${script(kind)}/settings`), deployments: await api(`/workers/scripts/${script(kind)}/deployments`) });
    const namespaces = (await api('/workers/durable_objects/namespaces?per_page=1000')).filter((n) => KINDS.map(script).includes(n.script))
      .map((n) => ({ id: n.id, script: n.script, class: n.class })).sort((a, b) => a.id.localeCompare(b.id));
    const containers = (await api('/containers/applications')).filter((a) => ['sandbox', 'builder'].some((k) => a.name?.startsWith(`${script(k)}-`)))
      .map((a) => ({ name: a.name, kind: a.name.startsWith(`${script('sandbox')}-`) ? 'sandbox' : 'builder', image: a.configuration?.image, namespace: a.durable_objects?.namespace_id ?? null }));
    return { at: new Date().toISOString(), workers, namespaces, containers, topology: await remote('/_gonvex/k19/topology'), tenants: await remote('/dev/tenants') };
  }
  const liveOf = (snap, kind) => snap.workers.find((w) => w.kind === kind);
  const versionOf = (w) => w.deployments.deployments[0].versions.map((v) => v.version_id).join(',');
  const imageOf = (snap, kind) => snap.containers.find((x) => x.kind === kind)?.image;
  const summary = (snap) => ({ workers: snap.workers.map((w) => [w.kind, versionOf(w), plainVars(w.settings.bindings).GONVEX_RUNTIME_VERSION?.slice(0, 8) ?? null]),
    maintenance: plainVars(liveOf(snap, 'kernel').settings.bindings).GONVEX_MAINTENANCE ?? null, releases: snap.topology.releases,
    images: Object.fromEntries(snap.containers.map((x) => [x.kind, x.image?.split('@')[1]?.slice(0, 15)])), namespaces: snap.namespaces.length,
    tenants: snap.tenants.tenants.map((t) => t.id) });

  /** Builds every config this release would deploy, merged with the captured live settings. */
  async function prepare(snap, { maintenance, catalogDir, configDir }) {
    const configs = await servingConfigs(name, configDir, { images: { ...cfg.images }, kernelUrl: url, ...stack });
    for (const kind of KINDS) {
      const config = releaseConfig(kind, configs[kind].config, liveOf(snap, kind).settings, { source: cfg.source, maintenance, catalogDir });
      if (stack.jurisdiction) assert.equal(config.vars.GONVEX_JURISDICTION, stack.jurisdiction, `${kind} jurisdiction var`);
      await save(configs[kind].path, config);
    }
    return configs;
  }
  const liveMaintenance = (snap) => plainVars(liveOf(snap, 'kernel').settings.bindings).GONVEX_MAINTENANCE === '1';
  const wantMaintenance = (snap, value) => (value === undefined ? liveMaintenance(snap) : (assert.ok(['on', 'off'].includes(value), 'maintenance=on|off'), value === 'on'));

  async function verify(snap, { only, catalog } = {}) {
    const after = await capture(), workers = [], problems = [];
    const check = (ok, text) => { if (!ok) problems.push(text); };
    for (const kind of KINDS) {
      const now = liveOf(after, kind), old = liveOf(snap, kind);
      const ids = (bs) => bs.filter((b) => !DERIVED.has(b.name)).map(({ text, ...rest }) => rest).sort((a, b) => a.name.localeCompare(b.name));
      check(same(ids(now.settings.bindings), ids(old.settings.bindings)), `${kind}: binding identity changed`);
      const vars = (bs) => Object.fromEntries(Object.entries(plainVars(bs)).filter(([n]) => !DERIVED.has(n)));
      check(same(vars(now.settings.bindings), vars(old.settings.bindings)), `${kind}: plain vars changed`);
      if (kind === 'runtime') check(now.settings.limits?.cpu_ms === 30000, 'runtime cpu_ms must stay 30000 (0089)');
      else check(same(now.settings.limits ?? null, old.settings.limits ?? null), `${kind}: limits changed`);
      const v = plainVars(now.settings.bindings);
      if (!only || only.includes(kind)) check(v.GONVEX_RUNTIME_VERSION === cfg.source, `${kind}: label ${v.GONVEX_RUNTIME_VERSION} is not ${cfg.source}`);
      if (stack.jurisdiction) {
        check(v.GONVEX_JURISDICTION === stack.jurisdiction, `${kind}: jurisdiction var`);
        for (const b of now.settings.bindings.filter((x) => x.type === 'r2_bucket')) check(b.jurisdiction === (b.name === 'BACKUPS' ? stack.backups?.jurisdiction ?? stack.jurisdiction : stack.jurisdiction), `${kind}: ${b.name} jurisdiction`);
      }
      if (stack.backups && (kind === 'kernel' || kind === 'runtime')) check(now.settings.bindings.find((b) => b.name === 'BACKUPS')?.bucket_name === (stack.backups.bucket ?? `${name}-backups`), `${kind}: BACKUPS binding`);
      workers.push({ kind, version: versionOf(now), label: v.GONVEX_RUNTIME_VERSION ?? null });
    }
    for (const [kind, image] of Object.entries(cfg.images ?? {})) if (!only || only.includes(kind)) check(imageOf(after, kind) === image, `${kind}: Container image is not the configured one`);
    check(same(after.namespaces, snap.namespaces), 'Durable Object namespaces changed');
    check(same(after.topology.releases, snap.topology.releases), 'app catalog changed');
    check(same(after.tenants.tenants.map((t) => t.id), snap.tenants.tenants.map((t) => t.id)), 'tenants changed');
    const report = { source: cfg.source, url, at: new Date().toISOString(), stack, images: cfg.images, catalog: catalog ?? null, workers, maintenance: liveMaintenance(after), releases: after.topology.releases, problems };
    await save(join(dir, 'deployment.json'), report);
    out({ phase: problems.length ? 'verify-failed' : 'verified', ...summary(after), problems });
    if (problems.length) process.exitCode = 1;
    return after;
  }

  if (command === 'capture') {
    const snap = await capture();
    assert.equal(snap.topology.deployment, null, 'a publication is in flight');
    await save(join(dir, 'capture.json'), snap);
    out({ phase: 'capture', ...summary(snap) });
    return;
  }

  if (command === 'catalog') {
    const snap = await json(join(dir, 'capture.json'));
    const { ReleaseBuilderCore, PRELUDE_SPECIFIER } = await import(join(src, 'cloudflare/control/operator/builder/core.ts'));
    const bucket = `${name}-releases`;
    const blobs = {
      get: async (key) => {
        assert.ok(key.startsWith('releases/'), 'the catalog reads only releases/');
        const r = await fetch(`https://api.cloudflare.com/client/v4/accounts/${c.accountId}/r2/buckets/${bucket}/objects/${key.split('/').map(encodeURIComponent).join('/')}`,
          { headers: { authorization: `Bearer ${c.apiToken}`, ...r2Headers(stack.jurisdiction) }, signal: AbortSignal.timeout(60000) });
        if (r.status === 404) return null;
        assert.equal(r.status, 200, `R2 release read answered ${r.status}`);
        const text = await r.text(); return { text: async () => text };
      },
      put: async () => { throw new Error('read only'); }, delete: async () => { throw new Error('read only'); },
    };
    const generated = join(dir, 'catalog'); await mkdir(generated, { recursive: true, mode: 0o700 });
    let count = 0;
    const target = {
      stage: async (files, version) => {
        for (const [path, text] of files) {
          const full = resolve(generated, path); assert.ok(!relative(generated, full).startsWith('..'), 'catalog path escapes');
          await mkdir(dirname(full), { recursive: true, mode: 0o700 }); await writeFile(full, text, { mode: 0o600 }); count++;
        }
        await save(join(dir, 'catalog.json'), { source: cfg.source, version, files: count, releases: snap.topology.releases, capturedAt: snap.at });
      },
      deploy: async () => { throw new Error('local generation only'); },
    };
    const input = snap.topology.releases.map(({ project, hash, generation }) => ({ project, hash, generation }));
    const built = await new ReleaseBuilderCore({ blobs, target, preludeSpecifier: PRELUDE_SPECIFIER }).activate(input);
    assert.equal(built.ok, true, built.error);
    out({ phase: 'catalog', files: count, version: built.version, releases: input });
    return;
  }

  if (command === 'plan' || command === 'deploy') {
    const snap = await json(join(dir, 'capture.json')), built = await json(join(dir, 'catalog.json'));
    assert.equal(built.capturedAt, snap.at, 'catalog was built from another capture: run catalog again');
    const now = await remote('/_gonvex/k19/topology');
    assert.ok(same(now.releases, snap.topology.releases), 'app catalog changed since capture: run capture and catalog again');
    assert.equal(now.deployment, null, 'a publication is in flight');
    const only = options.only ? options.only.split(',') : null; if (only) for (const k of only) assert.ok(KINDS.includes(k), `unknown component ${k}`);
    const maintenance = wantMaintenance(snap, options.maintenance);
    const configDir = join(dir, command === 'plan' ? 'plan' : 'deploy');
    const configs = await prepare(snap, { maintenance, catalogDir: join(dir, 'catalog'), configDir });
    // The live runtime and Actions code embed the catalog version they were built with.
    const liveCatalog = {};
    for (const kind of ['runtime', 'actions']) {
      const r = await fetch(`https://api.cloudflare.com/client/v4/accounts/${c.accountId}/workers/scripts/${script(kind)}`, { headers: { authorization: `Bearer ${c.apiToken}` } });
      const text = r.ok ? await r.text() : '';
      // The catalog version is a 16-hex string literal in releases.js / action-releases.js.
      liveCatalog[kind] = !r.ok ? `unreadable ${r.status}` : text.includes(JSON.stringify(built.version)) ? 'same' : 'different';
    }
    const changes = [];
    for (const kind of KINDS) if (!only || only.includes(kind)) changes.push(...workerChanges(kind, configs[kind].config, liveOf(snap, kind).settings, imageOf(snap, kind)));
    for (const kind of ['runtime', 'actions']) if ((!only || only.includes(kind)) && liveCatalog[kind] !== 'same') changes.push({ kind, what: 'catalog', live: liveCatalog[kind], next: built.version });
    const plan = { at: new Date().toISOString(), source: cfg.source, catalog: built.version, maintenance, only, changes, live: summary(snap) };
    await save(join(dir, `${command}.json`), plan);
    out({ phase: command === 'plan' ? 'plan' : 'pre-deploy', catalog: built.version, maintenance, unchanged: changes.length === 0, changes });
    if (options.expect === 'unchanged' && changes.length) throw new Error('expect=unchanged but the release differs from what is live (see changes)');
    for (const kind of DEPLOY_ORDER) {
      if (only && !only.includes(kind)) continue;
      const live = await api(`/workers/scripts/${script(kind)}/settings`);
      assert.deepEqual(live.bindings.map((b) => b.name).sort(), liveOf(snap, kind).settings.bindings.map((b) => b.name).sort(), `binding drift on ${kind} since capture`);
      const t0 = Date.now();
      const args = ['deploy', '--config', configs[kind].path, '--keep-vars', ...(command === 'plan' ? ['--dry-run', '--outdir', join(configDir, `bundle-${kind}`)] : [])];
      await deployConfig(args, c, configDir);
      out({ phase: command === 'plan' ? 'bundled' : 'deployed', kind, ms: Date.now() - t0 });
    }
    if (command === 'deploy') await verify(snap, { only, catalog: built.version });
    return;
  }

  if (command === 'verify') {
    const snap = await json(join(dir, 'capture.json'));
    await verify(snap, { only: options.only ? options.only.split(',') : null });
    return;
  }

  if (command === 'maintenance') {
    const value = flags[0]; assert.ok(['on', 'off'].includes(value), 'maintenance on|off');
    const snap = await capture();
    assert.equal(snap.topology.deployment, null, 'a publication is in flight');
    const label = plainVars(liveOf(snap, 'kernel').settings.bindings).GONVEX_RUNTIME_VERSION;
    assert.equal(label, cfg.source, `the live kernel runs ${label}; a maintenance switch never changes code (release ${cfg.source} with deploy)`);
    await save(join(dir, `maintenance-${value}-before.json`), snap);
    const configDir = join(dir, 'maintenance'), configs = await prepare(snap, { maintenance: value === 'on', catalogDir: null, configDir });
    const t0 = Date.now(); await deployConfig(['deploy', '--config', configs.kernel.path, '--keep-vars'], c, configDir);
    const after = await api(`/workers/scripts/${script('kernel')}/settings`);
    assert.equal(plainVars(after.bindings).GONVEX_MAINTENANCE, value === 'on' ? '1' : '0', 'maintenance var not applied');
    const probe = await fetch(url + '/auth/session', { signal: AbortSignal.timeout(30000) }).catch(() => null);
    out({ phase: 'maintenance', value, ms: Date.now() - t0, clientProbe: probe?.status ?? null });
    return;
  }

  if (command === 'app') {
    const project = options.project ?? cfg.projectId; assert.ok(project, 'project= or stack projectId required');
    assert.ok(options.manifest && options.hash, 'app manifest=<manifest.json> hash=<module hash>');
    const manifest = await json(options.manifest);
    assert.equal(manifest.module?.hash, options.hash, 'manifest module hash differs from hash=');
    manifest.project = project;
    const builder = await api(`/workers/scripts/${script('builder')}/settings`), bvar = plainVars(builder.bindings);
    if (stack.jurisdiction) assert.equal(bvar.GONVEX_BUILDER_RESIDENCY, '1', 'builder is not residency-aware: deploy a resident builder image with builderResidency first');
    assert.equal(JSON.parse(bvar.GONVEX_STACK_OPTIONS ?? '{}').jurisdiction ?? null, stack.jurisdiction, 'builder stack options differ from the stack config');
    assert.equal(bvar.GONVEX_RUNTIME_VERSION, cfg.source, `builder runs ${bvar.GONVEX_RUNTIME_VERSION}, not ${cfg.source}`);
    const before = await capture(); assert.equal(before.topology.deployment, null, 'a publication is in flight');
    const current = before.topology.releases.find((r) => r.project === project);
    const groups = await api('/tokens/permission_groups?per_page=500');
    const permissionGroups = BUILDER_TOKEN_PERMISSIONS.map((n) => { const g = groups.find((x) => x.name === n); assert.ok(g, `permission group ${n} not found`); return { id: g.id }; });
    const keyReply = await remote(`/dev/projects/${encodeURIComponent(project)}/key`, { method: 'POST' });
    assert.ok(typeof keyReply.projectKey === 'string' && keyReply.projectKey, 'project has no key');
    out({ phase: 'app-check', project, live: current ?? null, next: options.hash, maintenance: liveMaintenance(before), builder: bvar.GONVEX_RUNTIME_VERSION.slice(0, 8), tokenPermissions: BUILDER_TOKEN_PERMISSIONS });
    if (flags.includes('check')) return;
    const started = new Date().toISOString(), t0 = Date.now();
    const token = await api('/tokens', { method: 'POST', body: {
      name: `${name}-builder-${Date.now().toString(36)}`,
      expires_on: new Date(Date.now() + BUILDER_TOKEN_HOURS * 3600e3).toISOString().replace(/\.\d{3}Z$/, 'Z'),
      policies: [{ effect: 'allow', resources: { [`com.cloudflare.api.account.${c.accountId}`]: '*' }, permission_groups: permissionGroups }],
    } });
    let reply, attempts = 0; const requestId = randomUUID(), body = JSON.stringify(manifest);
    try {
      await api(`/workers/scripts/${script('builder')}/secrets`, { method: 'PUT', body: { name: 'CLOUDFLARE_API_TOKEN', text: token.value, type: 'secret_text' } });
      await new Promise((r) => setTimeout(r, 10000));
      for (;;) {
        attempts++;
        const r = await fetch(url + '/dev/sync', { method: 'POST', body, signal: AbortSignal.timeout(1_200_000),
          headers: { authorization: 'Bearer ' + keyReply.projectKey, 'x-gonvex-project-id': project, 'content-type': 'application/json', 'x-gonvex-sync-request-id': requestId } });
        const text = await r.text(); let j; try { j = JSON.parse(text); } catch { j = { raw: text.slice(0, 300) }; }
        reply = { status: r.status, ok: j.ok, functionCount: j.functionCount, error: typeof j.error === 'string' ? j.error.slice(0, 600) : j.raw, retryable: j.retryable };
        out({ phase: 'sync', attempt: attempts, ms: Date.now() - t0, ...reply });
        // The same request id makes a retry of a reset connection resume the same publication.
        if (r.ok || !(r.status === 503 && (j.retryable || /internal error|reset|Network connection lost/i.test(reply.error ?? ''))) || attempts >= 4) break;
        await new Promise((r) => setTimeout(r, 15000));
      }
    } finally {
      await api(`/workers/scripts/${script('builder')}/secrets/CLOUDFLARE_API_TOKEN`, { method: 'DELETE' }).catch((e) => out({ warning: 'builder token secret delete FAILED', error: e.message }));
      await api(`/tokens/${token.id}`, { method: 'DELETE' }).then(() => out({ token: token.id, deleted: true })).catch((e) => out({ warning: 'token delete FAILED', token: token.id, error: e.message }));
    }
    assert.equal(reply.status, 200, 'sync failed');
    const after = await capture(), workers = [], problems = [];
    for (const kind of ['runtime', 'actions']) {
      const now = liveOf(after, kind), old = liveOf(before, kind);
      const ids = (bs) => bs.map(({ text, ...rest }) => rest).sort((a, b) => a.name.localeCompare(b.name));
      if (!same(ids(now.settings.bindings), ids(old.settings.bindings))) problems.push(`${kind}: binding identity changed`);
      if (!same(plainVars(now.settings.bindings), plainVars(old.settings.bindings))) problems.push(`${kind}: plain vars changed`);
      if (!same(now.settings.limits ?? null, old.settings.limits ?? null)) problems.push(`${kind}: limits changed`);
      if (stack.jurisdiction) for (const b of now.settings.bindings.filter((x) => x.type === 'r2_bucket')) if (b.name !== 'BACKUPS' && b.jurisdiction !== stack.jurisdiction) problems.push(`${kind}: ${b.name} jurisdiction`);
      workers.push({ kind, before: versionOf(old), after: versionOf(now) });
    }
    if (!same(after.namespaces, before.namespaces)) problems.push('Durable Object namespaces changed');
    if (!same(after.tenants.tenants.map((t) => t.id), before.tenants.tenants.map((t) => t.id))) problems.push('tenants changed');
    const release = after.topology.releases.find((r) => r.project === project);
    if (release?.hash !== manifest.module.hash) problems.push('active release is not the new module');
    const result = { source: cfg.source, url, project, started, finished: new Date().toISOString(), ms: Date.now() - t0, attempts, requestId, module: manifest.module.hash,
      functionCount: reply.functionCount, before: before.topology.releases, after: after.topology.releases, workers, tokenId: token.id, problems };
    await save(join(dir, `app-${manifest.module.hash.slice(0, 12)}-${Date.now()}.json`), result);
    out({ phase: problems.length ? 'app-verify-failed' : 'app-verified', ms: result.ms, release, workers, problems, next: 'run capture and catalog again before any deploy' });
    if (problems.length) process.exitCode = 1;
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((e) => { console.error(JSON.stringify({ error: e.message })); process.exit(1); });
}
