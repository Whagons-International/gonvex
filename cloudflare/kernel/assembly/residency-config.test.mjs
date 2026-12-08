// Data residency in the deploy configs (deploy.mjs stackOptions/applyStack): every component of a jurisdiction stack.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { servingConfigs, stackOptions, stackOptionsFromEnv, DEFAULT_BACKUP_CRON } from './deploy.mjs';

const KINDS = ['kernel', 'runtime', 'actions', 'sandbox', 'builder'];
async function configs(options) {
  const dir = await mkdtemp(join(tmpdir(), 'gonvex-residency-'));
  try { return await servingConfigs('gonvex-cf-dev-residency', dir, { kernelUrl: 'https://k.example', ...options }); }
  finally { await rm(dir, { recursive: true, force: true }); }
}

test('a stack without a jurisdiction keeps its configs (observability and telemetry on, no jurisdiction anywhere)', async () => {
  const c = await configs({});
  for (const kind of KINDS) {
    assert.equal(c[kind].config.vars.GONVEX_JURISDICTION, undefined, kind);
    for (const b of c[kind].config.r2_buckets ?? []) assert.equal(b.jurisdiction, undefined, `${kind} ${b.binding}`);
    assert.equal(c[kind].config.vars.GONVEX_STACK_NAME, 'gonvex-cf-dev-residency');
  }
  assert.equal(c.kernel.config.observability.enabled, true);
  assert.ok(c.kernel.config.analytics_engine_datasets?.length);
  assert.equal(c.kernel.config.triggers, undefined);
  assert.ok(!c.kernel.config.r2_buckets.some((b) => b.binding === 'BACKUPS'));
});

test('a jurisdiction reaches every Worker and every R2 binding; logs and telemetry stores are off', async () => {
  const c = await configs({ jurisdiction: 'eu' });
  for (const kind of KINDS) {
    assert.equal(c[kind].config.vars.GONVEX_JURISDICTION, 'eu', kind);
    for (const b of c[kind].config.r2_buckets ?? []) assert.equal(b.jurisdiction, 'eu', `${kind} ${b.binding}`);
    assert.deepEqual(c[kind].config.observability, { enabled: false, logs: { enabled: false, invocation_logs: false } }, kind);
    assert.equal(c[kind].config.analytics_engine_datasets, undefined, kind);
  }
  // The fresh-deploy bootstraps inherit the same settings.
  assert.ok(c.bootstrap.config.r2_buckets.every((b) => b.jurisdiction === 'eu'));
  assert.ok(c.runtimeBootstrap.config.r2_buckets.every((b) => b.jurisdiction === 'eu'));
  assert.deepEqual(JSON.parse(c.builder.config.vars.GONVEX_STACK_OPTIONS), stackOptions({ jurisdiction: 'eu' }));
  assert.equal(c.builder.config.vars.GONVEX_BUILDER_RESIDENCY, undefined);
  assert.equal((await configs({ jurisdiction: 'eu', builderResidency: true })).builder.config.vars.GONVEX_BUILDER_RESIDENCY, '1');
  // Observability can be opted back into explicitly.
  assert.equal((await configs({ jurisdiction: 'eu', observability: true })).kernel.config.observability.enabled, true);
});

test('backups bind BACKUPS to the kernel and runtime only, in the jurisdiction, with a nightly cron', async () => {
  const c = await configs({ jurisdiction: 'eu', backups: true });
  for (const kind of ['kernel', 'runtime']) {
    assert.deepEqual(c[kind].config.r2_buckets.find((b) => b.binding === 'BACKUPS'), { binding: 'BACKUPS', bucket_name: 'gonvex-cf-dev-residency-backups', jurisdiction: 'eu' });
    assert.equal(c[kind].config.vars.GONVEX_BACKUP_PREFIX, 'nightly');
  }
  for (const kind of ['actions', 'sandbox', 'builder']) assert.ok(!(c[kind].config.r2_buckets ?? []).some((b) => b.binding === 'BACKUPS'), kind);
  assert.deepEqual(c.kernel.config.triggers, { crons: [DEFAULT_BACKUP_CRON] });
  assert.equal(c.runtime.config.triggers, undefined);
  // A stack without a jurisdiction may still keep its backups (or a one-time copy) in one.
  const out = await configs({ backups: { bucket: 'gonvex-cf-dev-other-backups', jurisdiction: 'eu', prefix: 'migration' } });
  assert.deepEqual(out.kernel.config.r2_buckets.find((b) => b.binding === 'BACKUPS'), { binding: 'BACKUPS', bucket_name: 'gonvex-cf-dev-other-backups', jurisdiction: 'eu' });
  assert.ok(out.kernel.config.r2_buckets.filter((b) => b.binding !== 'BACKUPS').every((b) => b.jurisdiction === undefined));
});

test('multi-region shared-stack config emits GONVEX_ALLOWED_REGIONS and regional R2 bindings', async () => {
  const c = await configs({ regions: ['default', 'eu'] });
  for (const kind of KINDS) {
    assert.equal(c[kind].config.vars.GONVEX_JURISDICTION, undefined, kind);
    assert.equal(c[kind].config.vars.GONVEX_ALLOWED_REGIONS, 'default,eu', kind);
    assert.equal(c[kind].config.vars.GONVEX_STORAGE_BUCKET_EU, 'gonvex-cf-dev-residency-files-eu', kind);
    assert.deepEqual(c[kind].config.observability, { enabled: false, logs: { enabled: false, invocation_logs: false } }, kind);
    assert.equal(c[kind].config.analytics_engine_datasets, undefined, kind);
  }
  for (const kind of ['kernel', 'runtime', 'actions', 'sandbox']) {
    const filesDefault = c[kind].config.r2_buckets.find((b) => b.binding === 'FILES');
    const filesEu = c[kind].config.r2_buckets.find((b) => b.binding === 'FILES_EU');
    assert.equal(filesDefault.jurisdiction, undefined, `${kind} FILES stays default`);
    assert.deepEqual(filesEu, { binding: 'FILES_EU', bucket_name: 'gonvex-cf-dev-residency-files-eu', jurisdiction: 'eu' }, kind);
  }
  assert.ok(!(c.builder.config.r2_buckets ?? []).some((b) => b.binding === 'FILES_EU'));
  assert.deepEqual(JSON.parse(c.builder.config.vars.GONVEX_STACK_OPTIONS), stackOptions({ regions: ['default', 'eu'] }));

  // Multi-region stack with an EU home jurisdiction: Control/RELEASES stay in EU, FILES stays default, FILES_EU is EU.
  const euHome = await configs({ jurisdiction: 'eu', regions: ['default', 'eu'] });
  assert.equal(euHome.kernel.config.vars.GONVEX_JURISDICTION, 'eu');
  assert.equal(euHome.kernel.config.vars.GONVEX_ALLOWED_REGIONS, 'default,eu');
  assert.equal(euHome.kernel.config.r2_buckets.find((b) => b.binding === 'RELEASES').jurisdiction, 'eu');
  assert.equal(euHome.kernel.config.r2_buckets.find((b) => b.binding === 'FILES').jurisdiction, undefined);
  assert.deepEqual(euHome.kernel.config.r2_buckets.find((b) => b.binding === 'FILES_EU'), {
    binding: 'FILES_EU', bucket_name: 'gonvex-cf-dev-residency-files-eu', jurisdiction: 'eu',
  });

  // Multi-region stack without default: emits both EU and FedRAMP files buckets and keeps RELEASES/FILES in home EU.
  const strict = await configs({ jurisdiction: 'eu', regions: ['eu', 'fedramp'] });
  assert.equal(strict.kernel.config.r2_buckets.find((b) => b.binding === 'FILES').jurisdiction, 'eu');
  assert.deepEqual(strict.kernel.config.r2_buckets.find((b) => b.binding === 'FILES_EU'), {
    binding: 'FILES_EU', bucket_name: 'gonvex-cf-dev-residency-files-eu', jurisdiction: 'eu',
  });
  assert.deepEqual(strict.kernel.config.r2_buckets.find((b) => b.binding === 'FILES_FEDRAMP'), {
    binding: 'FILES_FEDRAMP', bucket_name: 'gonvex-cf-dev-residency-files-fedramp', jurisdiction: 'fedramp',
  });
});

test('checkpoints bind CHECKPOINTS to kernel and runtime only, with jurisdiction, multi-region, and opt-in flag', async () => {
  const plain = await configs({});
  for (const kind of KINDS) {
    assert.ok(!(plain[kind].config.r2_buckets ?? []).some((b) => b.binding === 'CHECKPOINTS'), kind);
    assert.equal(plain[kind].config.vars.GONVEX_CHECKPOINTS_ENABLED, undefined, kind);
  }
  const c = await configs({ jurisdiction: 'eu', checkpoints: true });
  for (const kind of ['kernel', 'runtime']) {
    assert.deepEqual(
      c[kind].config.r2_buckets.find((b) => b.binding === 'CHECKPOINTS'),
      { binding: 'CHECKPOINTS', bucket_name: 'gonvex-cf-dev-residency-checkpoints', jurisdiction: 'eu' },
    );
    assert.equal(c[kind].config.vars.GONVEX_CHECKPOINTS_ENABLED, '1');
  }
  for (const kind of ['actions', 'sandbox', 'builder']) {
    assert.ok(!(c[kind].config.r2_buckets ?? []).some((b) => b.binding === 'CHECKPOINTS'), kind);
  }
  // Combining multi-region + checkpoints preserves both regional R2 files and CHECKPOINTS cleanly.
  const combined = await configs({ jurisdiction: 'eu', regions: ['default', 'eu'], checkpoints: true });
  assert.equal(combined.kernel.config.vars.GONVEX_ALLOWED_REGIONS, 'default,eu');
  assert.equal(combined.kernel.config.vars.GONVEX_CHECKPOINTS_ENABLED, '1');
  assert.deepEqual(
    combined.kernel.config.r2_buckets.find((b) => b.binding === 'CHECKPOINTS'),
    { binding: 'CHECKPOINTS', bucket_name: 'gonvex-cf-dev-residency-checkpoints', jurisdiction: 'eu' },
  );
  assert.deepEqual(
    combined.kernel.config.r2_buckets.find((b) => b.binding === 'FILES_EU'),
    { binding: 'FILES_EU', bucket_name: 'gonvex-cf-dev-residency-files-eu', jurisdiction: 'eu' },
  );
  assert.deepEqual(
    stackOptionsFromEnv(combined.builder.config.vars.GONVEX_STACK_OPTIONS),
    stackOptions({ jurisdiction: 'eu', regions: ['default', 'eu'], checkpoints: true }),
  );
  assert.throws(() => stackOptions({ jurisdiction: 'eu', checkpoints: { jurisdiction: 'fedramp' } }), /checkpoints in eu/);
  assert.throws(() => stackOptions({ checkpoints: { bucket: 'Bad_Bucket' } }), /checkpoint bucket name/);
});

test('stack options refuse what cannot be honoured', () => {
  assert.throws(() => stackOptions({ jurisdiction: 'us' }), /jurisdiction must be one of/);
  assert.throws(() => stackOptions({ jurisdiction: 'EU' }), /jurisdiction must be one of/);
  assert.throws(() => stackOptions({ regions: ['default', 'mars'] }), /must be one of/);
  assert.throws(() => stackOptions({ regions: [] }), /at least one/);
  assert.throws(() => stackOptions({ jurisdiction: 'eu', regions: ['default', 'fedramp'] }), /must be included in regions/);
  assert.throws(() => stackOptions({ regions: ['eu', 'fedramp'] }), /require a home jurisdiction/);
  assert.throws(() => stackOptions({ jurisdiction: 'eu', backups: { jurisdiction: 'fedramp' } }), /keeps its backups in eu/);
  assert.throws(() => stackOptions({ backups: { cron: '* *' } }), /five fields/);
  assert.throws(() => stackOptions({ backups: { bucket: 'Bad_Name' } }), /bucket name/);
  assert.deepEqual(stackOptionsFromEnv(''), stackOptions());
  assert.deepEqual(stackOptionsFromEnv(JSON.stringify(stackOptions({ jurisdiction: 'eu', backups: true }))), stackOptions({ jurisdiction: 'eu', backups: true }));
  assert.deepEqual(stackOptionsFromEnv(JSON.stringify(stackOptions({ regions: ['default', 'eu'] }))), stackOptions({ regions: ['default', 'eu'] }));
});
