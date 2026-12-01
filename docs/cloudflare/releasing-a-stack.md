# Releasing to an existing Cloudflare stack

`cloudflare/kernel/assembly/deploy.mjs` creates a stack. `cloudflare/kernel/assembly/release-stack.mjs` releases new
code onto one that already runs: framework code (the five Workers) and app code (a project's module through
`/dev/sync`). It keeps the stack's Durable Object namespaces, bindings, secrets, operator vars, limits, stack options
(jurisdiction, backups, builder residency) and published app catalog.

## Inputs

A stack file without secrets:

```json
{
  "name": "gonvex-cf-dev-example",
  "url": "https://gonvex-cf-dev-example.<subdomain>.workers.dev",
  "accountId": "<account>",
  "projectId": "<default project for app releases>",
  "source": "<40-hex framework commit to release>",
  "stack": { "jurisdiction": "eu", "backups": true, "builderResidency": true },
  "images": { "sandbox": "registry…@sha256:…", "builder": "registry…@sha256:…" },
  "stateDir": "/private/dir/for/evidence"
}
```

- `source-dir=<checkout>` is the framework checkout to release (default: the tool's own repository). Its HEAD must
  equal `source` and its tracked files must be clean. It needs `pnpm install --filter '@gonvex/cloudflare...'`.
  Every Worker is labelled `GONVEX_RUNTIME_VERSION=<source>`.
- Cloudflare: the credential wrapper's `$WHAGONS_CREDENTIAL_FILE` (`accountId`, `apiToken`), or
  `CLOUDFLARE_ACCOUNT_ID` / `CLOUDFLARE_API_TOKEN`. `app` also creates and deletes an account API token, so the token
  needs API Tokens Write.
- The stack's admin key: `admin-key-file=<file>` (JSON `{adminKey}` or the bare key) or `$GONVEX_ADMIN_KEY`. `app`
  reads the project's sync key with it (`POST /dev/projects/<id>/key`), so no project key is stored anywhere.

Nothing the tool prints or writes contains a credential. `stateDir` holds the evidence: `capture.json`, the rebuilt
`catalog/`, `plan.json`, the deployed configs, wrangler logs and `deployment.json`.

## Framework release

```
node release-stack.mjs stack.json capture     # live Workers, namespaces, Container images, topology, tenants
node release-stack.mjs stack.json catalog     # rebuild releases.js / action-releases.js from <name>-releases
node release-stack.mjs stack.json plan        # wrangler --dry-run of every Worker + every difference from live
node release-stack.mjs stack.json deploy      # [maintenance=on|off] [only=kernel,…] [expect=unchanged]
node release-stack.mjs stack.json verify
```

- `catalog` rebuilds the catalog from the R2 releases bucket using the release builder's own core. The same releases
  give the same catalog version, so `plan` can confirm the live runtime and Actions still embed it.
- `plan` lists var, limit, Container image, R2 binding and catalog differences. Live plain vars win over the source
  defaults, except the stack-option vars (`GONVEX_STACK_*`, `GONVEX_JURISDICTION`, `GONVEX_BACKUP_PREFIX`,
  `GONVEX_BUILDER_RESIDENCY`). A redeploy of the live source and catalog plans no change.
- `deploy` refuses when the app catalog changed since `capture` (an app release happened in between: capture and
  catalog again). It deploys sandbox, builder, Actions, runtime, then the kernel. The kernel always gets
  `code_update_strategy: immediate` (a busy Control would otherwise keep running the old code and answer "does not
  implement the method"). `GONVEX_MAINTENANCE` is always written explicitly: `--keep-vars` would otherwise keep a
  stale value. `expect=unchanged` aborts before any write if the plan lists a difference.
- `verify` (also run after `deploy`) compares the live stack with the capture: binding identity, vars, limits,
  jurisdiction of every R2 binding, the backups binding, Container images, namespaces, catalog and tenants.

## Maintenance

`maintenance on|off` redeploys only the kernel, with `GONVEX_MAINTENANCE` set to `1` or `0`. It refuses unless the
live kernel already runs `source`, so the switch never changes code. While it is on, client traffic gets 503;
`/dev/*` and the builder's `/_gonvex/k19/*` still answer, so an app release can migrate tenants meanwhile.

## App release

```
node release-stack.mjs stack.json app manifest=<app>/gonvex/_generated/manifest.json hash=<module.hash> [project=<id>] [check]
```

The stack must run a resident builder (`images.builder` built from source that keeps `GONVEX_STACK_OPTIONS`, and
`builderResidency: true`); a jurisdiction stack refuses `/dev/sync` otherwise. The tool:

1. checks the manifest hash, the builder's residency, stack options and source label, and reads the project key
   (`check` stops here);
2. creates an account token (Workers Scripts Write + Account Settings Read, expiring after 2 hours), sets it as the
   builder's `CLOUDFLARE_API_TOKEN`, and posts the manifest to `/dev/sync` (control migrations, the tenant rollout,
   then the builder redeploys runtime and Actions with the stack's options);
3. deletes the builder secret and the token, even when the sync failed;
4. verifies that runtime and Actions kept their bindings, vars, limits and jurisdiction and that the project's active
   release is the new module.

Releases with tenant migrations: `maintenance on`, take a backup (`POST /_gonvex/backups/run`), `app`, then
`maintenance off`. Afterwards run `capture` and `catalog` again before any framework `deploy`.
