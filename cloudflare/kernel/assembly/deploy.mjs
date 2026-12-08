// Development-only composition deploy. Run solely under the approved Vault
// wrapper (or CI's existing Cloudflare secrets); never print credential values.
import { spawn } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createHash, randomBytes } from 'node:crypto';
const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, '../..');
const load = async (file) => JSON.parse((await readFile(file, 'utf8')).replace(/^\s*\/\/.*$/gm, ''));
export const developmentName = (name) => {
  if (!/^gonvex-cf-dev-[a-z0-9-]+$/.test(name) || name.length > 54) throw new Error('development name must start gonvex-cf-dev- and fit all companion names (54 characters)');
  return name;
};
export async function cloudflareCredentials() {
  const credential = process.env.WHAGONS_CREDENTIAL_FILE ? JSON.parse(await readFile(process.env.WHAGONS_CREDENTIAL_FILE, 'utf8'))
    : { accountId: process.env.CLOUDFLARE_ACCOUNT_ID, apiToken: process.env.CLOUDFLARE_API_TOKEN };
  if (!credential.accountId || !credential.apiToken) throw new Error('approved Cloudflare credential wrapper required');
  return credential;
}
export function accountApi(credentials) {
  return async (path, { method = 'GET', body, missing = false, headers = {} } = {}) => {
    const response = await fetch(`https://api.cloudflare.com/client/v4/accounts/${credentials.accountId}${path}`, {
      method, headers: { authorization: `Bearer ${credentials.apiToken}`, 'content-type': 'application/json', ...headers }, ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    if (missing && response.status === 404) return null;
    const reply = await response.json();
    if (!response.ok || reply.success === false) {
      if (missing && reply.errors?.some((e) => [10007, 10006, 10004].includes(e.code))) return null;
      throw new Error(`Cloudflare ${method} ${path} failed HTTP ${response.status}, codes ${(reply.errors ?? []).map((e) => e.code).join(',')}`);
    }
    return reply.success === undefined ? reply : reply.result;
  };
}

/**
 * 0089: CPU limit of the script that hosts tenant objects, the only stop for a synchronous runaway
 * Reducer (workerd cannot interrupt same-isolate JS). Pinned so it changes only with a ruling.
 * Revised by the lead 2026-11-20 (0089 "Revision", #552): 30000, not 5000. The platform budget is per
 * invocation, and calls that queue at a saturated tenant are delivered as ONE invocation, so 5000 bounded
 * a busy tenant's backlog (a burst of 5-7 concurrent cold loads reset -04 on dev), not one event.
 */
export const TENANT_CPU_LIMIT_MS = 30000;
export function assertTenantCpuLimit(config) {
  if (config.limits?.cpu_ms !== TENANT_CPU_LIMIT_MS) throw new Error(`tenant runtime limits.cpu_ms must be ${TENANT_CPU_LIMIT_MS} (0089), found ${config.limits?.cpu_ms}`);
  return config;
}

/** Jurisdictions a whole stack can use: Durable Objects and R2 both support them (kernel/assembly/residency.ts). */
export const STACK_JURISDICTIONS = ['eu', 'fedramp'];
/** Regions a multi-region shared stack may allow (`GONVEX_ALLOWED_REGIONS`). */
export const ALLOWED_REGIONS = ['default', ...STACK_JURISDICTIONS];
/** Daily, at a quiet hour for Europe (UTC). */
export const DEFAULT_BACKUP_CRON = '17 2 * * *';

/**
 * The stack-wide settings beyond names (docs/cloudflare/data-residency.md), normalized and validated:
 * - `jurisdiction`: stack home jurisdiction (`eu` | `fedramp`). On a single-jurisdiction stack (`regions` unset),
 *   every Durable Object namespace and R2 bucket of the stack is restricted to it.
 * - `regions`: opt-in multi-region shared-stack allowlist (e.g. `['default', 'eu']`). Sets `GONVEX_ALLOWED_REGIONS`
 *   on every Worker and emits regional R2 bindings (`FILES_EU`, `FILES_FEDRAMP`) + `GONVEX_STORAGE_BUCKET_<REGION>`
 *   on every Worker that binds `FILES`. Workers Logs and Analytics Engine default off whenever any jurisdiction is used.
 * - `backups`: `{ bucket?, jurisdiction?, cron?, prefix? }` binds BACKUPS (default `<name>-backups`, in the stack's
 *   jurisdiction) to the kernel and runtime and schedules the nightly backup (backups.ts).
 * - `checkpoints`: `{ bucket?, jurisdiction? }` binds CHECKPOINTS (default `<name>-checkpoints`, in the stack's
 *   jurisdiction) to the kernel and runtime and enables periodic WLP1 base checkpoints (checkpoints.ts).
 * - `builderResidency`: the builder image passes these settings on when it redeploys the runtime (built from source
 *   that has GONVEX_STACK_OPTIONS). A residency stack whose builder image lacks it refuses /dev/sync (builder.ts).
 */
export function stackOptions({ jurisdiction = null, regions = null, backups = null, checkpoints = null, observability, telemetry, builderResidency = false } = {}) {
  if (jurisdiction !== null && jurisdiction !== undefined && jurisdiction !== '' && !STACK_JURISDICTIONS.includes(jurisdiction)) {
    throw new Error(`jurisdiction must be one of ${STACK_JURISDICTIONS.join(', ')}`);
  }
  const j = jurisdiction || null;
  let r = null;
  if (regions !== null && regions !== undefined && regions !== '') {
    const rawList = Array.isArray(regions) ? regions : typeof regions === 'string' ? regions.split(',') : null;
    if (!rawList) throw new Error(`regions must be an array or comma-separated list of ${ALLOWED_REGIONS.join(', ')}`);
    const normalized = [];
    for (const item of rawList) {
      if (typeof item !== 'string') throw new Error(`regions entry must be one of ${ALLOWED_REGIONS.join(', ')}`);
      const token = item.trim();
      if (!token) continue;
      if (!ALLOWED_REGIONS.includes(token)) throw new Error(`regions entry ${JSON.stringify(token)} must be one of ${ALLOWED_REGIONS.join(', ')}`);
      if (!normalized.includes(token)) normalized.push(token);
    }
    if (normalized.length === 0) throw new Error(`regions must contain at least one of ${ALLOWED_REGIONS.join(', ')}`);
    if (j && !normalized.includes(j)) throw new Error(`jurisdiction ${j} must be included in regions (${normalized.join(', ')})`);
    if (!j && !normalized.includes('default')) throw new Error(`regions without default (${normalized.join(', ')}) require a home jurisdiction`);
    r = normalized;
  }
  let b = null;
  if (backups) {
    const { bucket = null, jurisdiction: bj = j, cron = DEFAULT_BACKUP_CRON, prefix = 'nightly' } = backups === true ? {} : backups;
    if (bj !== null && !STACK_JURISDICTIONS.includes(bj)) throw new Error(`backup jurisdiction must be one of ${STACK_JURISDICTIONS.join(', ')}`);
    if (j && bj !== j) throw new Error(`a ${j} stack keeps its backups in ${j}`);
    if (bucket !== null && !/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(bucket)) throw new Error('backup bucket name is invalid');
    if (!/^[A-Za-z0-9._-]+$/.test(prefix)) throw new Error('backup prefix is invalid');
    if (typeof cron !== 'string' || cron.trim().split(/\s+/).length !== 5) throw new Error('backup cron must have five fields');
    b = { bucket, jurisdiction: bj, cron, prefix };
  }
  let c = null;
  if (checkpoints) {
    const { bucket = null, jurisdiction: cj = j } = checkpoints === true ? {} : checkpoints;
    if (cj !== null && !STACK_JURISDICTIONS.includes(cj)) throw new Error(`checkpoint jurisdiction must be one of ${STACK_JURISDICTIONS.join(', ')}`);
    if (j && cj !== j) throw new Error(`a ${j} stack keeps its checkpoints in ${j}`);
    if (bucket !== null && !/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(bucket)) throw new Error('checkpoint bucket name is invalid');
    c = { bucket, jurisdiction: cj };
  }
  const hasJurisdiction = !!j || (r !== null && r.some((region) => region !== 'default'));
  return {
    jurisdiction: j,
    ...(r !== null ? { regions: r } : {}),
    backups: b,
    ...(c ? { checkpoints: c } : {}),
    observability: observability ?? !hasJurisdiction,
    telemetry: telemetry ?? !hasJurisdiction,
    builderResidency: !!builderResidency,
  };
}

/** GONVEX_STACK_OPTIONS (builder Container env) → the options its redeploys must keep. Absent: none. */
export function stackOptionsFromEnv(text) {
  if (!text) return stackOptions();
  return stackOptions(JSON.parse(text));
}

export async function servingConfigs(name, directory, { kernelUrl, images = {}, ...stackSettings } = {}) {
  developmentName(name); await mkdir(directory, { recursive: true, mode: 0o700 });
  const stack = stackOptions(stackSettings);
  const configs = {};
  for (const [kind, file] of [['kernel', join(root, 'wrangler.jsonc')], ...['runtime', 'actions', 'sandbox', 'builder'].map((kind) => [kind, join(here, `${kind}.wrangler.jsonc`)])]) {
    const config = await load(file), dir = dirname(file);
    config.name = kind === 'kernel' ? name : `${name}-${kind}`;
    config.main = resolve(dir, config.main);
    config.alias = Object.fromEntries(Object.entries(config.alias ?? {}).map(([key, value]) => [key, resolve(dir, value)]));
    for (const binding of config.durable_objects?.bindings ?? []) if (binding.script_name) binding.script_name = binding.class_name === 'AssemblyTenant' ? `${name}-runtime` : binding.class_name === 'ActionHost' ? `${name}-actions` : name;
    for (const service of config.services ?? []) service.service = `${name}-${service.binding === 'RELEASE_BUILDER' ? 'builder' : service.binding === 'RUNTIME_CATALOG' ? 'runtime' : service.binding === 'ACTIONS_CATALOG' ? 'actions' : service.binding.toLowerCase()}`;
    for (const workflow of config.workflows ?? []) { workflow.name = `${name}-actions`; if (workflow.script_name) workflow.script_name = `${name}-actions`; }
    for (const bucket of config.r2_buckets ?? []) bucket.bucket_name = `${name}-${bucket.binding.toLowerCase()}`;
    for (const queue of [...(config.queues?.producers ?? []), ...(config.queues?.consumers ?? [])]) queue.queue = `${name}-rollout`;
    for (const dataset of config.analytics_engine_datasets ?? []) dataset.dataset = `${name}-telemetry`;
    for (const container of config.containers ?? []) {
      if (images[kind]) container.image = images[kind];
      else { container.image = resolve(dir, container.image); container.image_build_context = resolve(dir, container.image_build_context); }
    }
    config.vars = { ...config.vars, GONVEX_STORAGE_BUCKET: `${name}-files`, ...(kernelUrl ? { GONVEX_PUBLIC_URL: kernelUrl } : {}) };
    if (kind === 'builder') Object.assign(config.vars, { GONVEX_KERNEL_SCRIPT: name, GONVEX_KERNEL_URL: kernelUrl });
    applyStack(kind, name, config, stack);
    configs[kind] = { config, path: join(directory, `${kind}.json`) };
  }
  assertTenantCpuLimit(configs.runtime.config);
  for (const { config, path } of Object.values(configs)) await writeFile(path, JSON.stringify(config), { mode: 0o600 });
  const bootstrap = { ...configs.kernel.config, services: [], workflows: [], durable_objects: {...configs.kernel.config.durable_objects,bindings:configs.kernel.config.durable_objects.bindings.filter(b=>b.name!=='TENANT')} };
  configs.bootstrap = { config: bootstrap, path: join(directory, 'bootstrap.json') };
  await writeFile(configs.bootstrap.path, JSON.stringify(bootstrap), { mode: 0o600 });
  // Fresh deploy bootstrap for -runtime must omit ActionHost (which binds -actions before -actions exists; CF 10061).
  const runtimeBootstrap = {
    ...configs.runtime.config,
    services: [],
    workflows: [],
    durable_objects: {
      ...configs.runtime.config.durable_objects,
      bindings: (configs.runtime.config.durable_objects?.bindings ?? []).filter((b) => b.class_name !== 'ActionHost'),
    },
  };
  configs.runtimeBootstrap = { config: runtimeBootstrap, path: join(directory, 'runtime-bootstrap.json') };
  await writeFile(configs.runtimeBootstrap.path, JSON.stringify(runtimeBootstrap), { mode: 0o600 });
  return configs;
}

/** Applies the stack-wide settings (`stackOptions`) to one component's config. */
export function applyStack(kind, name, config, stack) {
  config.vars = { ...config.vars, GONVEX_STACK_NAME: name };
  const regions = Array.isArray(stack.regions) ? stack.regions : null;
  const multiRegion = regions !== null && (regions.length > 1 || regions[0] !== (stack.jurisdiction ?? 'default'));
  if (stack.jurisdiction) {
    config.vars.GONVEX_JURISDICTION = stack.jurisdiction;
    for (const bucket of config.r2_buckets ?? []) {
      // On a multi-region stack that admits `default`, `FILES` stays in default while `FILES_<REGION>` holds jurisdictional files.
      if (multiRegion && bucket.binding === 'FILES' && regions.includes('default')) continue;
      bucket.jurisdiction = stack.jurisdiction;
    }
  }
  if (regions) {
    config.vars.GONVEX_ALLOWED_REGIONS = regions.join(',');
    const hasFiles = (config.r2_buckets ?? []).some((b) => b.binding === 'FILES');
    for (const region of regions) {
      if (region === 'default') continue;
      const suffix = region.toUpperCase();
      const bucketName = `${name}-files-${region}`;
      if (hasFiles) {
        const binding = `FILES_${suffix}`;
        config.r2_buckets = [...(config.r2_buckets ?? []).filter((b) => b.binding !== binding),
          { binding, bucket_name: bucketName, jurisdiction: region }];
      }
      config.vars[`GONVEX_STORAGE_BUCKET_${suffix}`] = bucketName;
    }
  }
  if (!stack.observability) config.observability = { enabled: false, logs: { enabled: false, invocation_logs: false } };
  if (!stack.telemetry) delete config.analytics_engine_datasets;
  if (stack.backups && (kind === 'kernel' || kind === 'runtime')) {
    const bucket = stack.backups.bucket ?? `${name}-backups`;
    config.r2_buckets = [...(config.r2_buckets ?? []).filter((b) => b.binding !== 'BACKUPS'),
      { binding: 'BACKUPS', bucket_name: bucket, ...(stack.backups.jurisdiction ? { jurisdiction: stack.backups.jurisdiction } : {}) }];
    config.vars.GONVEX_BACKUP_PREFIX = stack.backups.prefix;
    if (kind === 'kernel') config.triggers = { crons: [stack.backups.cron] };
  }
  if (stack.checkpoints && (kind === 'kernel' || kind === 'runtime')) {
    const bucket = stack.checkpoints.bucket ?? `${name}-checkpoints`;
    config.r2_buckets = [...(config.r2_buckets ?? []).filter((b) => b.binding !== 'CHECKPOINTS'),
      { binding: 'CHECKPOINTS', bucket_name: bucket, ...(stack.checkpoints.jurisdiction ? { jurisdiction: stack.checkpoints.jurisdiction } : {}) }];
    config.vars.GONVEX_CHECKPOINTS_ENABLED = '1';
  }
  if (kind === 'builder') {
    config.vars.GONVEX_STACK_OPTIONS = JSON.stringify(stack);
    if (stack.builderResidency) config.vars.GONVEX_BUILDER_RESIDENCY = '1';
  }
  return config;
}

/** Grace between SIGTERM and SIGKILL of a write's process group at its deadline (inside TARGET_ATTEMPT_LEASE_MS's margin). */
export const DEADLINE_KILL_GRACE_MS = 15_000;

/**
 * Runs a command in its own process group. At `deadline` the whole group gets SIGTERM, then SIGKILL after
 * `graceMs`. The result settles only once every process holding the child's stdio has gone, so nothing the
 * command started can still write after the caller sees the failure.
 */
export function runBounded(command, args, { cwd, env, deadline, graceMs = DEADLINE_KILL_GRACE_MS, maxOutput = 2 * 1024 * 1024 } = {}) {
  return new Promise((ok, fail) => {
    const child = spawn(command, args, { cwd, env, stdio: ['ignore', 'pipe', 'pipe'], detached: true });
    let output = '', truncated = false, killed = false, hard;
    const capture = (part) => { output += part; if (output.length > maxOutput) { output = output.slice(-maxOutput); truncated = true; } };
    child.stdout.on('data', capture); child.stderr.on('data', capture);
    const group = (signal) => { try { process.kill(-child.pid, signal); } catch (error) { if (error.code !== 'ESRCH') throw error; } };
    const timer = deadline === undefined ? undefined : setTimeout(() => {
      killed = true; output += '\n[deadline: SIGTERM to process group]\n'; group('SIGTERM');
      hard = setTimeout(() => { output += '[deadline grace over: SIGKILL to process group]\n'; group('SIGKILL'); }, graceMs);
    }, Math.max(0, deadline - Date.now()));
    child.on('error', (error) => { clearTimeout(timer); clearTimeout(hard); fail(error); });
    // 'close' waits for every holder of the pipes (the whole group unless something detached further).
    child.on('close', (code, signal) => {
      clearTimeout(timer); clearTimeout(hard);
      if (killed) group('SIGKILL');
      ok({ code, signal, killed, output: (truncated ? '[earlier output truncated]\n' : '') + output });
    });
  });
}

/** `deadline` (epoch ms): the wrangler process group is stopped then (runBounded) and the write reported as failed. */
export async function deployConfig(args, credentials, directory, { deadline } = {}) {
  const env = { ...process.env, CLOUDFLARE_ACCOUNT_ID: credentials.accountId, CLOUDFLARE_API_TOKEN: credentials.apiToken,
    WRANGLER_SEND_METRICS: 'false', CI: '1', TMPDIR: join(directory, 'tmp') };
  delete env.WHAGONS_CREDENTIAL_FILE;
  await mkdir(env.TMPDIR, { recursive: true });
  const { code, signal, killed, output } = await runBounded(join(root, 'node_modules/.bin/wrangler'), args, { cwd: root, env, deadline });
  // Keep raw deployment diagnostics private. API/credential failure text can include context.
  await writeFile(join(directory, `wrangler-${Date.now()}.log`), output, { mode: 0o600 });
  const codes=[...new Set([...output.matchAll(/\[code:\s*(\d{1,8})\]/g)].map(match=>match[1]))].slice(0,8);
  if (code === 0 && !killed) return output;
  throw new Error(`wrangler ${args[0]} ${killed ? 'stopped at its target write deadline' : `exited ${code ?? signal}`}${codes.length?`; provider codes ${codes.join(',')}`:''}; private diagnostics in ${directory}`);
}

/**
 * The public origin the composition signs storage URLs with and the builder calls back.
 * Defaults to the workers.dev URL. An override (e.g. a Worker custom domain that an image proxy
 * accepts as a source) must be a bare https origin.
 */
export function publicOrigin(name, workersSubdomain, override) {
  if (override === undefined || override === null || override === '') return `https://${name}.${workersSubdomain}.workers.dev`;
  let url;
  try { url = new URL(override); } catch { throw new Error('public URL override must be an absolute URL'); }
  if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash || (url.pathname !== '/' && url.pathname !== ''))
    throw new Error('public URL override must be a bare https origin');
  return url.origin;
}

/** R2 REST calls for a bucket in `jurisdiction` must say so (header `cf-r2-jurisdiction`); a default bucket must not. */
export const r2Headers = (jurisdiction) => (jurisdiction ? { 'cf-r2-jurisdiction': jurisdiction } : {});

/** Creates the bucket in `jurisdiction` unless it exists there; refuses one that exists outside it. */
export async function ensureBucket(api, bucket, jurisdiction) {
  const found = await api(`/r2/buckets/${bucket}`, { missing: true, headers: r2Headers(jurisdiction) });
  if (found) {
    if ((found.jurisdiction ?? 'default') !== (jurisdiction ?? 'default')) throw new Error(`bucket ${bucket} exists in ${found.jurisdiction ?? 'default'}, not ${jurisdiction ?? 'default'}`);
    return found;
  }
  return api('/r2/buckets', { method: 'POST', body: { name: bucket }, headers: r2Headers(jurisdiction) });
}

export async function deployAssembly({ name, directory, images, secrets = {}, publicUrl, stack: stackSettings = {} }) {
  const stack = stackOptions(stackSettings);
  developmentName(name); directory = resolve(directory);
  const credentials = await cloudflareCredentials(), api = accountApi(credentials);
  // Require explicit immutable Container identities. Build is a separate admitted phase.
  for (const kind of ['sandbox', 'builder']) if (!/@sha256:[a-f0-9]{64}$/.test(images?.[kind]??'')) throw new Error(`immutable ${kind} Container image digest required before deployment`);
  const prior = await api(`/workers/scripts/${name}/settings`, {missing:true});
  if(prior && prior.bindings?.find(b=>b.name==='TENANT')?.script_name!==`${name}-runtime`)throw new Error('existing monolith requires the reviewed topology transfer; refuse new tenant namespace');
  if(prior&&(!secrets.GONVEX_STORAGE_SECRET||!secrets.GONVEX_RELEASE_BUILDER_TOKEN))throw new Error('existing composition requires retained storage and builder secrets; implicit rotation refused');
  const subdomain = await api('/workers/subdomain');
  const url = publicOrigin(name, subdomain.subdomain, publicUrl);
  const configs = await servingConfigs(name, directory, { images, kernelUrl: url, ...stack });
  const resources = [];
  const regions = Array.isArray(stack.regions) ? stack.regions : null;
  const multiRegion = regions !== null && (regions.length > 1 || regions[0] !== (stack.jurisdiction ?? 'default'));
  for (const suffix of ['releases', 'files']) {
    const bucket = `${name}-${suffix}`;
    const bucketJurisdiction = multiRegion && suffix === 'files' && regions.includes('default') ? null : stack.jurisdiction;
    await ensureBucket(api, bucket, bucketJurisdiction);
    resources.push({ kind: 'r2', name: bucket, jurisdiction: bucketJurisdiction });
  }
  if (regions) {
    for (const region of regions) {
      if (region === 'default') continue;
      const bucket = `${name}-files-${region}`;
      await ensureBucket(api, bucket, region);
      resources.push({ kind: 'r2', name: bucket, jurisdiction: region });
    }
  }
  if (stack.backups) {
    const bucket = stack.backups.bucket ?? `${name}-backups`;
    await ensureBucket(api, bucket, stack.backups.jurisdiction);
    resources.push({ kind: 'r2', name: bucket, jurisdiction: stack.backups.jurisdiction });
  }
  if (stack.checkpoints) {
    const bucket = stack.checkpoints.bucket ?? `${name}-checkpoints`;
    await ensureBucket(api, bucket, stack.checkpoints.jurisdiction);
    resources.push({ kind: 'r2', name: bucket, jurisdiction: stack.checkpoints.jurisdiction });
  }
  const queueName = `${name}-rollout`;
  const queues = await api(`/queues?name=${encodeURIComponent(queueName)}`);
  const queue = queues.find((q) => q.queue_name === queueName) ?? await api('/queues', { method: 'POST', body: { queue_name: queueName } });
  resources.push({ kind: 'queue', name: queueName, id: queue.queue_id });
  const existing = await api(`/workers/scripts/${name}/settings`, { missing: true });
  if (!existing) await deployConfig(['deploy', '--config', configs.bootstrap.path], credentials, directory);
  const token = secrets.GONVEX_RELEASE_BUILDER_TOKEN??randomBytes(32).toString('hex');
  const storageSecret = secrets.GONVEX_STORAGE_SECRET??randomBytes(32).toString('hex');
  const rootSecrets = { GONVEX_STORAGE_SECRET: storageSecret, ...secrets, GONVEX_RELEASE_BUILDER_TOKEN: token };
  for (const [key, value] of Object.entries(rootSecrets)) await api(`/workers/scripts/${name}/secrets`, { method: 'PUT', body: { name: key, text: value, type: 'secret_text' } });
  if (!existing) await deployConfig(['deploy', '--config', configs.runtimeBootstrap.path], credentials, directory);
  // X13g (0094 B): the Actions script (which defines ActionHost) deploys before the runtime that binds it.
  // Deploying it resets every tenant's ActionHost and fails in-flight interactive agent Actions (each at most
  // once, via the X13b sweep); see 0094 "Operational consequences".
  for (const kind of ['sandbox', 'actions', 'runtime', 'builder']) await deployConfig(['deploy', '--config', configs[kind].path, '--keep-vars'], credentials, directory);
  for (const kind of ['runtime', 'actions', 'sandbox']) await api(`/workers/scripts/${name}-${kind}/secrets`, { method: 'PUT', body: { name: 'GONVEX_STORAGE_SECRET', text: rootSecrets.GONVEX_STORAGE_SECRET, type: 'secret_text' } });
  for(const [key,value]of Object.entries(rootSecrets))if(key.startsWith('GONVEX_DEV_TRANSFER_'))await api(`/workers/scripts/${name}-runtime/secrets`,{method:'PUT',body:{name:key,text:value,type:'secret_text'}});
  const builderSecrets = { GONVEX_RELEASE_BUILDER_TOKEN: token, CLOUDFLARE_ACCOUNT_ID: credentials.accountId, CLOUDFLARE_API_TOKEN: credentials.apiToken };
  for (const [key, value] of Object.entries(builderSecrets)) await api(`/workers/scripts/${name}-builder/secrets`, { method: 'PUT', body: { name: key, text: value, type: 'secret_text' } });
  await deployConfig(['deploy', '--config', configs.kernel.path, '--keep-vars'], credentials, directory);
  const workers = [];
  for (const kind of ['kernel', 'runtime', 'actions', 'sandbox', 'builder']) {
    const script = configs[kind].config.name;
    const deployments = await api(`/workers/scripts/${script}/deployments`);
    const settings = await api(`/workers/scripts/${script}/settings`);
    workers.push({ kind, name: script, deployments, configHash: createHash('sha256').update(await readFile(configs[kind].path)).digest('hex'),
      bindings: settings.bindings?.map(({ name, type, class_name, script_name, service, dataset, bucket_name }) => ({ name, type, class_name, script_name, service, dataset, bucket_name })), limits: settings.limits });
  }
  const evidence = { name, url, at: new Date().toISOString(), images, stack, resources, workers };
  await writeFile(join(directory, 'deployment.json'), JSON.stringify(evidence, null, 2));
  return evidence;
}

/** Removes only this exact branch's development composition, including its data buckets. */
export async function deleteAssembly({ name, directory, jurisdiction = null, regions = null }) {
  // Backups buckets are never deleted here: they outlive the stack they protect.
  developmentName(name); directory = resolve(directory);
  const credentials = await cloudflareCredentials(), api = accountApi(credentials);
  const removed = [];
  for (const kind of ['-sandbox', '-actions', '-runtime', '-builder', '']) {
    const script = `${name}${kind}`;
    if (!await api(`/workers/scripts/${script}/settings`, { missing: true })) continue;
    await deployConfig(['delete', '--name', script, '--force'], credentials, directory);
    removed.push({ kind: 'worker', name: script });
  }
  const queues = await api(`/queues?name=${encodeURIComponent(`${name}-rollout`)}`);
  for (const queue of queues.filter((queue) => queue.queue_name === `${name}-rollout`)) {
    await api(`/queues/${queue.queue_id}`, { method: 'DELETE' });
    removed.push({ kind: 'queue', name: queue.queue_name });
  }
  const normalizedRegions = Array.isArray(regions) ? regions : null;
  const multiRegion = normalizedRegions !== null && (normalizedRegions.length > 1 || normalizedRegions[0] !== (jurisdiction ?? 'default'));
  const bucketsToDelete = [
    { bucket: `${name}-releases`, jurisdiction },
    { bucket: `${name}-files`, jurisdiction: multiRegion && normalizedRegions.includes('default') ? null : jurisdiction },
    ...(normalizedRegions ?? []).filter((r) => r !== 'default').map((r) => ({ bucket: `${name}-files-${r}`, jurisdiction: r })),
  ];
  const deadline = Date.now() + 120_000;
  for (const { bucket, jurisdiction: bucketJurisdiction } of bucketsToDelete) {
    const headers = r2Headers(bucketJurisdiction);
    if (!await api(`/r2/buckets/${bucket}`, { missing: true, headers })) continue;
    for (;;) {
      if (Date.now() > deadline) throw new Error('owned development bucket cleanup exceeded its finite budget');
      const page = await api(`/r2/buckets/${bucket}/objects?limit=1000`, { headers });
      const objects = Array.isArray(page) ? page : page.objects;
      if (!Array.isArray(objects)) throw new Error('R2 object list shape unsupported; no inferred cleanup');
      if (!objects.length) break;
      for (const object of objects) await api(`/r2/buckets/${bucket}/objects/${encodeURIComponent(object.key)}`, { method: 'DELETE', headers });
    }
    await api(`/r2/buckets/${bucket}`, { method: 'DELETE', headers });
    removed.push({ kind: 'r2', name: bucket });
  }
  await writeFile(join(directory, 'cleanup.json'), JSON.stringify({ name, at: new Date().toISOString(), removed }, null, 2));
  return removed;
}
