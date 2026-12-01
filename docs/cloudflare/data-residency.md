# Data residency on Cloudflare

A Gonvex Cloudflare stack can keep all of its stored data in one jurisdiction (`eu` or `fedramp`), so a customer whose
data must stay in the EU gets a stack whose Durable Objects and R2 buckets are created and kept in the EU.

## What the switch does

Deploy with `stack: { jurisdiction: 'eu' }` (`deployAssembly`) or pass `jurisdiction: 'eu'` to `servingConfigs`:

| Piece | Effect |
| --- | --- |
| Durable Objects | `GONVEX_JURISDICTION=eu` on all five Workers. Every exported class and default handler goes through `resident` / `residentHandler` (`kernel/assembly/residency.ts`). Each `env` they receive has every Durable Object namespace replaced once by `namespace.jurisdiction('eu')`, so every `getByName` / `idFromName` / `get` addresses an EU object. Call sites stay unchanged. |
| Fail closed | An unknown `GONVEX_JURISDICTION` value throws. A resident object whose own id carries another jurisdiction, or none, refuses to construct. |
| R2 | Every `r2_buckets` binding gets `"jurisdiction": "eu"`. `deployAssembly` creates `<name>-releases`, `<name>-files` (and `<name>-backups`) with `cf-r2-jurisdiction: eu`, and refuses a same-named bucket that exists elsewhere. |
| Workers Logs / observability | Off (`observability.enabled=false`, logs off), because their storage is not restricted to the jurisdiction. `wrangler tail` still streams live logs without storing them. Opt back in with `observability: true`. |
| Analytics Engine telemetry | The `TELEMETRY_EVENTS` dataset binding is dropped (its storage is not restricted). Opt back in with `telemetry: true`. |
| Release builder | Its Container image redeploys the runtime from the source baked into the image. The builder Worker passes `GONVEX_STACK_OPTIONS` to the Container, and `targets.mjs` keeps those settings on every redeploy. If the image may predate this, `/dev/sync` is refused on a jurisdiction stack unless the deploy marks the image with `builderResidency: true`. Without that guard, an older image would redeploy the runtime without the jurisdiction. |

Evidence: `GET /_gonvex/residency?tenant=<id>` (admin key) returns the jurisdiction of the Control and tenant ids,
measured from the namespaces, plus each object's own `gonvexResidency()`: its id's jurisdiction and the
`cdn-cgi/trace` colo the object runs in.

Local workerd does not implement jurisdictions ("Jurisdiction restrictions are not implemented in workerd"). The unit
tests (`kernel/assembly/residency-test`) therefore use fake namespaces. Real placement is proven on a deployed stack
through the route above.

## Tenant regions and location hints in the control catalog

`gonvex_cf_tenant_regions` (`control/operator/regions.ts`) records the hard region (`eu`, `fedramp`, or `null` for default)
and optional best-effort Cloudflare Durable Object `location_hint` each tenant was created for. Existing Control DOs
upgrade idempotently (`installRegionSchema` adds `location_hint` when absent without touching existing rows).

- `POST /dev/tenants` accepts optional `region` and `locationHint`.
  - When `region` is absent, the tenant inherits the stack's home jurisdiction (or default when unset).
  - Official `locationHint` values (`LOCATION_HINTS` in `kernel/assembly/residency.ts`): `wnam`, `enam`, `sam`,
    `weur`, `eeur`, `apac`, `oc`, `afr`, `me`.
  - `locationHint` is validated for compatibility with any hard jurisdiction: `eu` admits only absent, `weur`, or
    `eeur`; `fedramp` admits only absent, `wnam`, or `enam`. Unknown or conflicting values are refused (422) before
    anything is written.
  - A region the stack cannot place is refused (422) before anything is written: on a single-jurisdiction or default
    stack, any region that differs from the stack's is refused; on a multi-region stack, any region outside
    `GONVEX_ALLOWED_REGIONS` is refused.
- `GET /dev/tenants` reports `region` and `locationHint` only when set. A tenant with neither keeps the exact
  reference tenant shape.
- Control includes `region` and `locationHint` on `TenantRoute` (omitted when unset) so Gateway, Ingress, Actions,
  Sandbox, Rollout, Prewarm, and Backups all address the tenant Durable Object through one centralized helper
  (`tenantStub(env, tenantId, placement)` in `kernel/assembly/residency.ts`), passing `{ locationHint }` into
  `namespace.getByName` / `namespace.get`.

### Preserving placement during P03 tenant transfer and staging migration

Cloudflare pins a Durable Object's location on its first instantiation. To avoid pinning migrated LATAM/EU/APAC
tenants to the operator machine's region (e.g. US-West), P03 transfer and the staging migration orchestrator propagate
placement on every request (starting with `wipe`):

- `POST /__tenant-transfer/t/<tenantId>/<op>` (`kernel/assembly/tenant-transfer.ts`) reads `region` / `locationHint`
  from query parameters or headers (`x-gonvex-region`, `x-gonvex-location-hint`), fails closed (422) on unknown,
  disallowed, or conflicting values, and routes via `tenantStub`.
- `ObjectClient` (`tools/tenant-transfer/src/transfer.mjs`) accepts optional `region` and `locationHint` and sends
  them as headers.
- `scripts/migrate-staging.mjs` accepts per-tenant `region` / `locationHint` (plus manifest-level `defaultRegion` /
  `defaultLocationHint`), validates them during `plan` and `run` (fail closed before touching remote objects or
  routing), persists them in the migration state file, and passes them to both `ObjectClient` and the routing flip.

## Multi-region shared stacks (`GONVEX_ALLOWED_REGIONS`)

Existing single-jurisdiction stacks (`GONVEX_JURISDICTION=eu|fedramp`) remain 100% fail-closed and unchanged by
default. To host tenants from more than one region on one stack, opt in explicitly with `stack: { regions: ['default', 'eu'] }`
(`deployAssembly` / `servingConfigs`) or `GONVEX_ALLOWED_REGIONS=default,eu`:

| Piece | Effect |
| --- | --- |
| Allowed regions | `GONVEX_ALLOWED_REGIONS` (comma-separated subset of `default`, `eu`, `fedramp`) is set on all five Workers. `admitRegion` / `admitPlacement` admit any region in the set (`region: "default"` explicitly selects a non-jurisdiction tenant even when the stack has a home jurisdiction) and refuse anything outside it (422). |
| Per-tenant DO routing | `residentEnv` keeps Control, Gateway, Ingress, and other stack-level namespaces in the stack's home jurisdiction (`GONVEX_JURISDICTION`, if set), while leaving `TENANT` and `ACTION_HOST` dynamic. `tenantNamespace(env, region)` and `tenantStub(env, tenantId, placement)` select `env.TENANT.jurisdiction(region)` for `eu`/`fedramp` and `env.TENANT` for default tenants. |
| Strict `assertResidentObject` | On a single-jurisdiction stack, asserts `id.jurisdiction === GONVEX_JURISDICTION`. On a multi-region stack, asserts `(id.jurisdiction ?? "default")` is in `GONVEX_ALLOWED_REGIONS`, refusing any object outside the allowed set (including unrestricted objects when `"default"` is not allowed). |
| Per-region R2 files buckets | `servingConfigs` emits `FILES_EU` (`<name>-files-eu`, `jurisdiction: "eu"`) and/or `FILES_FEDRAMP` (`<name>-files-fedramp`, `jurisdiction: "fedramp"`) plus `GONVEX_STORAGE_BUCKET_<REGION>` on `kernel`, `runtime`, `actions`, and `sandbox`. `filesBucket(env, region)` selects the matching regional bucket and fails closed (throws) if a required regional binding is missing. Existing `_gonvex_files.bucket` rows remain readable via `filesBucketByName`. |
| Observability & telemetry | Workers Logs and Analytics Engine default off whenever `regions` includes any jurisdiction (`eu` or `fedramp`), unless explicitly opted back in with `observability: true` / `telemetry: true`. |
| Control stays home | Accounts and memberships are global, so Control itself stays in the stack's home jurisdiction (`GONVEX_JURISDICTION`, or default if unset). A multi-region stack that hosts EU tenants whose accounts must remain in the EU should set `stack: { jurisdiction: 'eu', regions: ['default', 'eu'] }` so Control stays in `eu` while non-EU tenants can still be placed in `default` with a per-tenant `locationHint`. |
| Moving a tenant between regions | Snapshot and restore (`/_gonvex/backups/restore` accepts optional `region` and `locationHint`) into the target namespace, followed by updating the tenant's placement record in Control. |

## Snapshots, backups and restore

`kernel/assembly/snapshot.ts` writes a consistent, checksummed copy of one SQLite Durable Object (its tables and its
KV) to R2:

- **Consistent.** Every read of a snapshot runs inside one `blockConcurrencyWhile`, after every queued Reducer of a
  tenant. The compressed parts are uploaded after the block, so R2 latency never blocks the object. The manifest
  records `blockedMs`.
- **Layout.** `manifest.json` is written last, so a snapshot without it is incomplete. The rows are in
  `part-NNNNNN.json.gz` files (P03 wire format, at most 4 MiB of JSON each, SHA-256 of each part in the manifest), and
  `kv.json.gz` holds a tagged JSON that is exact for structured-clone values; anything it cannot represent throws.
- **Checksummed.** The manifest records each table's row count and content SHA-256, using the P03 `RowHasher` that the
  tenant import also verifies.
- **Restore** (`restoreStep`, one part per call) only fills an **empty** object. It verifies each part's SHA-256,
  recreates the schema, rows, sequences, triggers and FTS, and restores KV. It skips stack-local KV
  (`gateway:`, `control/watchers/`, `session-recovery*`, `autoscale-*`). It then checks every table checksum against
  the manifest, the schema, `quick_check` and FTS integrity. Only then does it report `done`, and the object resets.

Kernel routes (admin key; 404 without it):

```
POST /_gonvex/backups/run       {"prefix"?}       Control + every live tenant now
GET  /_gonvex/backups/latest                      the last nightly index
POST /_gonvex/backups/restore   {"object":"control"|"tenant","tenant"?,"prefix"}
POST /_gonvex/backups/drill     {"prefix"}          restore into a scratch object, verify, wipe it
GET  /_gonvex/residency?tenant=<id>
```

Nightly backups are enabled with `stack: { backups: true }` (or `{ bucket, jurisdiction, cron, prefix }`). This binds
`BACKUPS` to the kernel and the runtime and adds a cron trigger (default `17 2 * * *` UTC) that writes
`nightly/<time>/{control,tenants/<id>}` plus `index.json` and `nightly/latest.json`. Retention is an R2 lifecycle rule
on the backups bucket.

**Restore drills (tested restores).** After every nightly backup the cron restores the Control snapshot (and on
Sundays UTC every tenant snapshot) into a fresh scratch object `restore-drill-*`. It verifies checksums, schema,
`quick_check` and FTS, then wipes the object. The result is in `index.json` → `drills`, and `ok` is false if any drill
failed. `GONVEX_BACKUP_DRILL=0` turns this off. Run one by hand with `POST /_gonvex/backups/drill`.

**Moving a stack into a jurisdiction.** Bind the old stack's `BACKUPS` to a bucket in the target jurisdiction
(`backups: { bucket, jurisdiction: 'eu', prefix: 'migration' }`). Stop client traffic to the old stack
(`GONVEX_MAINTENANCE=1` on its kernel: client traffic gets 503; the admin `/_gonvex/` routes, `/dev/*` and the
release builder's `/_gonvex/k19/*` still answer, so an app release can migrate tenants meanwhile) and run a
backup there. Deploy the new stack with `jurisdiction: 'eu'` and the same bucket, then restore Control and each
tenant. The data goes from the old objects to EU R2 to the new EU objects, and never leaves Cloudflare. Copy the
releases and files buckets object by object, verifying SHA-256.

**Deploying this to an existing stack.** The kernel's objects use the default code-update strategy, so a busy
Control can keep running the previous code (and answer "does not implement the method") until it goes idle.
Deploy the kernel with `durable_objects.code_update_strategy: { mode: "immediate" }` to restart it at once.
`cloudflare/kernel/assembly/release-stack.mjs` does this and keeps the stack options; see
[releasing-a-stack.md](releasing-a-stack.md).

## What still leaves the jurisdiction

- **Compute.** Workers code, including a resident object's stateless callers, runs in the Cloudflare data centre
  nearest the request. Requests from outside the EU are processed outside it. Stored data does not move.
- **Edge cache.** Responses Cloudflare caches (static assets) live at the colos that serve them.
- **Workflows and Queues.** These have no jurisdiction control. `ACTION_WORKFLOW` instance payloads and `rollout`
  queue messages are stored wherever Cloudflare places them. Keep personal data out of Workflow params (pass ids).
- **Workers Logs, observability and Analytics Engine,** if they are re-enabled.
- **Container images and Containers.** The sandbox and builder containers run wherever Cloudflare schedules them. The
  builder holds no tenant data. The sandbox reads tenant files while a query runs.
- **The operator's machine and CI** whenever data is pulled out through the operator routes.
