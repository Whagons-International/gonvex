import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";
import test from "node:test";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const dockerfile = readFileSync(path.join(root, "Dockerfile.runtime"), "utf8");
const persistentRoot = "/var/lib/gonvex";
const moduleRoot = "/opt/gonvex/go";
const moduleCache = `${moduleRoot}/pkg/mod`;
const buildCache = "/var/cache/gonvex/go-build";
const temporaryBuildRoot = "/var/cache/gonvex/tmp";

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

test("runtime compiler state stays visible when persistent and tmpfs roots are mounted", () => {
  const buildStart = dockerfile.indexOf("FROM runtime-base AS build\n");
  const runtimeStart = dockerfile.indexOf("\nFROM runtime-base\n", buildStart);
  assert.ok(buildStart >= 0 && runtimeStart > buildStart);
  const build = dockerfile.slice(buildStart, runtimeStart);
  const runtime = dockerfile.slice(runtimeStart + 1);

  assert.match(build, new RegExp(`GOCACHE=${buildCache}`));
  assert.match(build, new RegExp(`GOMODCACHE=${moduleCache}`));
  assert.match(build, new RegExp(`GOPATH=${moduleRoot}`));
  assert.match(runtime, new RegExp(`GOCACHE=${buildCache}`));
  assert.match(runtime, new RegExp(`GOMODCACHE=${moduleCache}`));
  assert.match(runtime, new RegExp(`GOPATH=${moduleRoot}`));
  assert.match(runtime, new RegExp(`TMPDIR=${temporaryBuildRoot}(?:\\s|$)`));
  assert.match(
    runtime,
    new RegExp(`COPY --from=build[^\\n]* ${moduleCache} ${moduleCache}`),
  );
  for (const compilerPath of [moduleRoot, moduleCache, buildCache, temporaryBuildRoot]) {
    assert.equal(
      compilerPath.startsWith(`${persistentRoot}/`),
      false,
      `${compilerPath} must not be hidden by the production volume`,
    );
  }
  assert.equal(
    temporaryBuildRoot === "/tmp" || temporaryBuildRoot.startsWith("/tmp/"),
    false,
    `${temporaryBuildRoot} must not live on the production noexec tmpfs`,
  );
  assert.match(runtime, /GONVEX_DATA_DIR=\/var\/lib\/gonvex\/data/);
  assert.doesNotMatch(dockerfile, /COPY --from=build[^\n]* \/go\/pkg\/mod/);
  assert.match(runtime, /WORKDIR \/var\/lib\/gonvex\nUSER 0:0/);
  assert.doesNotMatch(runtime, /useradd|groupadd|chown/);
});

test("both runtime stages inherit the Debian Brotli security update", () => {
  const stages = [...dockerfile.matchAll(/^FROM (\S+)(?: AS (\S+))?$/gm)];
  assert.equal(stages.length, 3);
  assert.match(stages[0][1], /^golang:1\.26@sha256:[a-f0-9]{64}$/);
  assert.equal(stages[0][2], "runtime-base");
  assert.equal(stages[1][1], "runtime-base");
  assert.equal(stages[2][1], "runtime-base");
  const base = dockerfile.slice(stages[0].index, stages[1].index);
  assert.match(base, /apt-get update/);
  assert.match(base, /apt-get install -y --no-install-recommends --only-upgrade libbrotli1/);
  assert.match(base, /dpkg --compare-versions .*dpkg-query .*libbrotli1.* ge '1\.1\.0-2\+deb13u1'/);
});
