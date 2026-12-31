// release-stack.mjs: how a release merges live settings into the source configs and what its plan reports.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { servingConfigs } from './deploy.mjs';
import { parseArgs, releaseConfig, validateStackConfig, workerChanges, plainVars, KINDS } from './release-stack.mjs';

const SOURCE = 'a'.repeat(40), OLD = 'b'.repeat(40), NAME = 'gonvex-cf-dev-release', URL = 'https://k.example';
const IMAGE = 'registry.example/x@sha256:' + '1'.repeat(64);
async function configs(stack = { jurisdiction: 'eu', backups: true, builderResidency: true }) {
  const dir = await mkdtemp(join(tmpdir(), 'gonvex-release-'));
  try { return await servingConfigs(NAME, dir, { kernelUrl: URL, images: { sandbox: IMAGE, builder: IMAGE }, ...stack }); }
  finally { await rm(dir, { recursive: true, force: true }); }
}
const vars = (o) => Object.entries(o).map(([name, text]) => ({ type: 'plain_text', name, text }));
/** A live Worker as the Cloudflare settings API returns it, made from what the same source would deploy. */
function liveFrom(config, overrides = {}) {
  const v = { ...config.vars, GONVEX_RUNTIME_VERSION: OLD, ...overrides };
  if (config.name === NAME) v.GONVEX_MAINTENANCE ??= '0';
  const buckets = (config.r2_buckets ?? []).map((b) => ({ type: 'r2_bucket', name: b.binding, bucket_name: b.bucket_name, ...(b.jurisdiction ? { jurisdiction: b.jurisdiction } : {}) }));
  return { bindings: [...vars(v), ...buckets, { type: 'secret_text', name: 'GONVEX_STORAGE_SECRET' }], limits: config.limits };
}

test('arguments: key=value options and bare flags', () => {
  assert.deepEqual(parseArgs(['s.json', 'deploy', 'only=kernel,runtime', 'maintenance=on', 'check']),
    { config: 's.json', command: 'deploy', options: { only: 'kernel,runtime', maintenance: 'on' }, flags: ['check'] });
});

test('stack config: a full source SHA, a bare origin and digest-pinned Container images', () => {
  const ok = { name: NAME, url: URL, accountId: 'acc', source: SOURCE, stateDir: '/tmp/x', images: { builder: IMAGE } };
  assert.equal(validateStackConfig(ok), ok);
  assert.throws(() => validateStackConfig({ ...ok, source: 'abc123' }), /full commit SHA/);
  assert.throws(() => validateStackConfig({ ...ok, url: URL + '/path' }), /bare https origin/);
  assert.throws(() => validateStackConfig({ ...ok, images: { builder: 'registry.example/x:latest' } }), /pinned by digest/);
  assert.throws(() => validateStackConfig({ ...ok, images: { kernel: IMAGE } }), /only sandbox and builder/);
});

test('live vars win except the stack-option vars; the label and maintenance flag are always written', async () => {
  const c = await configs();
  const live = liveFrom(c.kernel.config, { GONVEX_PRESENCE: '0', GONVEX_JURISDICTION: 'stale', OPERATOR_ONLY: 'kept', GONVEX_MAINTENANCE: '1' });
  const k = releaseConfig('kernel', structuredClone(c.kernel.config), live, { source: SOURCE, maintenance: false, catalogDir: null });
  assert.equal(k.vars.GONVEX_PRESENCE, '0');
  assert.equal(k.vars.OPERATOR_ONLY, 'kept');
  assert.equal(k.vars.GONVEX_JURISDICTION, 'eu');
  assert.equal(k.vars.GONVEX_RUNTIME_VERSION, SOURCE);
  assert.equal(k.vars.GONVEX_MAINTENANCE, '0', 'written explicitly, never left to --keep-vars');
  assert.deepEqual(k.durable_objects.code_update_strategy, { mode: 'immediate' });
  const on = releaseConfig('kernel', structuredClone(c.kernel.config), live, { source: SOURCE, maintenance: true, catalogDir: null });
  assert.equal(on.vars.GONVEX_MAINTENANCE, '1');
});

test('the catalog is aliased into runtime and Actions, and the runtime keeps its pinned CPU limit', async () => {
  const c = await configs();
  const r = releaseConfig('runtime', structuredClone(c.runtime.config), { ...liveFrom(c.runtime.config), limits: { cpu_ms: 5000 } }, { source: SOURCE, maintenance: false, catalogDir: '/state/catalog' });
  assert.equal(r.alias['gonvex:releases'], '/state/catalog/releases.js');
  assert.equal(r.limits.cpu_ms, 30000);
  assert.equal(r.vars.GONVEX_MAINTENANCE, undefined, 'only the kernel carries the maintenance flag');
  const a = releaseConfig('actions', structuredClone(c.actions.config), liveFrom(c.actions.config), { source: SOURCE, maintenance: false, catalogDir: '/state/catalog' });
  assert.equal(a.alias['gonvex:action-releases'], '/state/catalog/action-releases.js');
});

test('transfer settings never become vars', async () => {
  const c = await configs();
  assert.throws(() => releaseConfig('kernel', structuredClone(c.kernel.config), liveFrom(c.kernel.config, { GONVEX_DEV_TRANSFER_KEY: 'x' }), { source: SOURCE, maintenance: false }), /transfer settings/);
});

test('plan: a redeploy of the live source reports nothing; each real difference is listed', async () => {
  const c = await configs();
  for (const kind of KINDS) {
    const live = liveFrom(c[kind].config, { GONVEX_RUNTIME_VERSION: SOURCE });
    const next = releaseConfig(kind, structuredClone(c[kind].config), live, { source: SOURCE, maintenance: false, catalogDir: '/c' });
    assert.deepEqual(workerChanges(kind, next, { ...live, limits: next.limits }, next.containers?.[0]?.image), [], kind);
  }
  const live = liveFrom(c.builder.config);
  const next = releaseConfig('builder', structuredClone(c.builder.config), live, { source: SOURCE, maintenance: false });
  const changes = workerChanges('builder', next, live, 'registry.example/x@sha256:' + '2'.repeat(64));
  assert.deepEqual(changes.map((x) => [x.what, x.name ?? null]).sort(), [['image', null], ['var', 'GONVEX_RUNTIME_VERSION']]);
  const k = releaseConfig('kernel', structuredClone(c.kernel.config), liveFrom(c.kernel.config, { GONVEX_RUNTIME_VERSION: SOURCE }), { source: SOURCE, maintenance: true });
  assert.deepEqual(workerChanges('kernel', k, liveFrom(c.kernel.config, { GONVEX_RUNTIME_VERSION: SOURCE }), undefined).map((x) => [x.name, x.live, x.next]), [['GONVEX_MAINTENANCE', '0', '1']]);
  const moved = liveFrom(c.runtime.config, { GONVEX_RUNTIME_VERSION: SOURCE });
  moved.bindings = moved.bindings.map((b) => (b.type === 'r2_bucket' ? { ...b, jurisdiction: undefined } : b));
  const r = releaseConfig('runtime', structuredClone(c.runtime.config), moved, { source: SOURCE, maintenance: false });
  assert.ok(workerChanges('runtime', r, { ...moved, limits: r.limits }, undefined).some((x) => x.what === 'r2'), 'a bucket jurisdiction change is a difference');
});

test('plainVars reads only plain-text bindings', () => {
  assert.deepEqual(plainVars([{ type: 'plain_text', name: 'A', text: '1' }, { type: 'secret_text', name: 'S' }]), { A: '1' });
});
