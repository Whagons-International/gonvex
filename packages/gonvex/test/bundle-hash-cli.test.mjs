import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const cli = fileURLToPath(new URL("../dist/index.js", import.meta.url));
const fixturePath = fileURLToPath(new URL("../../../pkg/projectbundle/testdata/hash_compatibility.json", import.meta.url));

test("dev emits the canonical cross-language source bundle hash", () => {
  const fixture = JSON.parse(readFileSync(fixturePath, "utf8"));
  const project = mkdtempSync(join(tmpdir(), "gonvex-cli-bundle-hash-"));
  try {
    writeFileSync(join(project, "gonvex.json"), JSON.stringify({ project: "bundle-hash-test" }));
    for (const [path, encodedContent] of Object.entries(fixture.files)) {
      assert.match(path, /^app\//);
      const target = join(project, "gonvex", path.slice("app/".length));
      mkdirSync(dirname(target), { recursive: true });
      writeFileSync(target, Buffer.from(encodedContent, "base64"));
    }

    const environment = Object.fromEntries(
      Object.entries(process.env).filter(([, value]) => !value?.trimStart().startsWith("()")),
    );
    spawnSync(
      process.execPath,
      [cli, "dev", "--project", project, "--runtime-url", "http://127.0.0.1:65534", "--once"],
      { env: environment, encoding: "utf8" },
    );

    const manifest = JSON.parse(readFileSync(join(project, "gonvex", "_generated", "manifest.json"), "utf8"));
    assert.deepEqual(manifest.bundle.files, fixture.files);
    assert.equal(manifest.bundle.hash, fixture.canonicalHash);

    const legacy = createHash("sha256");
    for (const path of Object.keys(manifest.bundle.files).sort()) {
      legacy.update(`${path}:${manifest.bundle.files[path]};`);
    }
    assert.equal(legacy.digest("hex"), fixture.legacyTypeScriptHash);
    assert.notEqual(manifest.bundle.hash, fixture.legacyTypeScriptHash);
  } finally {
    rmSync(project, { recursive: true, force: true });
  }
});
