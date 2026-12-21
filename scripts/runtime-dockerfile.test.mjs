import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";
import test from "node:test";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const dockerfile = readFileSync(path.join(root, "Dockerfile.runtime"), "utf8");
const packageJSON = JSON.parse(readFileSync(path.join(root, "package.json"), "utf8"));
const localCompose = readFileSync(path.join(root, "docker-compose.yml"), "utf8");
const productionCompose = readFileSync(path.join(root, "docker-compose.production.yml"), "utf8");
const persistentRoot = "/var/lib/gonvex";

test("dashboard ships the builder's Node binary on matching Alpine without package managers", () => {
  const dashboard = readFileSync(path.join(root, "Dockerfile.dashboard"), "utf8");
  const images = [...dashboard.matchAll(/^FROM (\S+)(?: AS \S+)?$/gm)].map((match) => match[1]);
  assert.equal(images.length, 2, "check both dashboard stages");
  assert.match(images[0], /^node:22\.24\.0-alpine3\.25@sha256:[a-f0-9]{64}$/);
  assert.match(images[1], /^alpine:3\.25@sha256:[a-f0-9]{64}$/);
  const runtime = dashboard.slice(dashboard.lastIndexOf("\nFROM "));
  assert.match(runtime, /^COPY --from=build \/usr\/local\/bin\/node \/usr\/local\/bin\/node$/m);
  assert.match(runtime, /'zlib>=1\.4-r0'/);
  assert.doesNotMatch(runtime, /\b(?:npm|pnpm|yarn|corepack)\b/);
  assert.match(runtime, /^USER node$/m);
});

test("runtime image contains no application compiler or Go plugin state", () => {
  const stages = dockerfile.split(/(?=^FROM )/m).filter((stage) => stage.startsWith("FROM "));
  const build = stages.find((stage) => / AS rust-build\s*$/m.test(stage));
  const runtime = stages.at(-1);
  assert.ok(build, "Rust build stage must exist");
  assert.ok(runtime, "runtime stage must exist");

  assert.match(build, /^FROM rust:1\.94-bookworm AS rust-build$/m);
  assert.match(build, /cargo build --locked --release/);
  assert.match(build, /-p gonvex-admin/);
  assert.match(build, /-p gonvex-runtime/);
  assert.match(runtime, /^FROM debian:bookworm-slim/m);
  assert.match(runtime, /GONVEX_DATA_DIR=\/data/);
  assert.doesNotMatch(runtime, /GOCACHE|GOMODCACHE|GOPATH|GONVEX_PLUGIN_CACHE_DIR|GONVEX_MODULE_ROOT/);
  assert.doesNotMatch(dockerfile, /^FROM golang:/m);
  assert.doesNotMatch(dockerfile, /buildmode=plugin|plugin\.Open|project bundle|synced project bundles/i);
  assert.match(runtime, /COPY --from=rust-build \/out\/gonvex-admin \/usr\/local\/bin\/gonvex-admin/);
  assert.match(runtime, /WORKDIR \/var\/lib\/gonvex\nUSER 0:0/);
  assert.doesNotMatch(runtime, /useradd|groupadd|chown/);
});

test("runtime has no Go sandbox runner or compiler dependency", () => {
  assert.equal(
    existsSync(path.join(root, "server/internal/sandbox/go_runner.go")),
    false,
    "the removed Go sandbox runner must not return",
  );
  const runtime = dockerfile.split(/(?=^FROM )/m).filter((stage) => stage.startsWith("FROM ")).at(-1);
  assert.ok(runtime);
  assert.doesNotMatch(runtime, /golang|\bgo\s+run\b|GOCACHE|GOMODCACHE|GOPATH/i);
});

test("runtime image always contains and supervises the Rust TypeScript module host", () => {
  const stages = dockerfile.split(/(?=^FROM )/m).filter((stage) => stage.startsWith("FROM "));
  const rustBuild = stages.find((stage) => / AS rust-build\s*$/m.test(stage));
  const runtime = stages.at(-1);
  assert.ok(rustBuild, "Rust module-host build stage must exist");
  assert.ok(runtime, "runtime stage must exist");

  assert.match(rustBuild, /COPY rust\/Cargo\.toml rust\/Cargo\.lock \.\//);
  assert.match(rustBuild, /COPY rust\/crates \.\/crates/);
  assert.match(rustBuild, /-p gonvex-module-host/);
  assert.match(
    runtime,
    /COPY --from=rust-build \/out\/gonvex-module-host \/usr\/local\/bin\/gonvex-module-host/,
  );
  assert.match(runtime, /GONVEX_MODULE_HOST_ENABLED=true/);
  assert.match(runtime, /GONVEX_MODULE_HOST_BINARY=\/usr\/local\/bin\/gonvex-module-host/);
  assert.match(runtime, /COPY --from=rust-build \/out\/gonvex-sandbox-worker \/usr\/local\/bin\/gonvex-sandbox-worker/);
  assert.match(runtime, /GONVEX_SANDBOX_WORKER_BINARY=\/usr\/local\/bin\/gonvex-sandbox-worker/);
});

test("local runtime development starts the Rust server and selects its workers", () => {
  const command = packageJSON.scripts?.["dev:runtime"] ?? "";
  assert.match(command, /cargo build --locked --manifest-path rust\/Cargo\.toml -p gonvex-module-host -p gonvex-sandbox-worker/);
  assert.match(command, /GONVEX_MODULE_HOST_BINARY=.*rust\/target\/debug\/gonvex-module-host/);
  assert.match(command, /GONVEX_SANDBOX_WORKER_BINARY=.*rust\/target\/debug\/gonvex-sandbox-worker/);
  assert.match(command, /cargo run --locked --manifest-path rust\/Cargo\.toml -p gonvex-runtime/);
  assert.doesNotMatch(command, /\bair\b|\bgo run\b/);
});

test("compose deployments keep every database in the SQLite data directory", () => {
  for (const [name, compose] of [["local", localCompose], ["production", productionCompose]]) {
    assert.match(compose, /GONVEX_DATA_DIR: \/data\n/, `${name} compose must place SQLite databases in /data`);
    assert.match(compose, /- [a-z-]*sqlite-data:\/data\n/, `${name} compose must persist /data`);
    assert.doesNotMatch(compose, /DATABASE_URL|postgres/i, `${name} compose must not configure a database server`);
    assert.doesNotMatch(compose, /GONVEX_LANDLORD_DATABASE_URL:/, `${name} compose must not configure the legacy landlord alias`);
    assert.doesNotMatch(compose, /GOCACHE|GOMODCACHE|GONVEX_PLUGIN_CACHE_DIR/, `${name} compose must not configure removed Go application caches`);
    assert.match(compose, /GONVEX_SANDBOX_ENABLED: \$\{GONVEX_SANDBOX_ENABLED:-false\}/, `${name} sandbox must be opt-in`);
    assert.match(compose, /cap_add:\s*\n\s*- CHOWN\s*\n\s*- SYS_CHROOT\s*\n\s*- SETUID\s*\n\s*- SETGID/, `${name} must let the runtime prepare the workspace and let the worker chroot and drop privileges`);
  }
});
