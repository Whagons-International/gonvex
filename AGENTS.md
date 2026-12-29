# AGENTS.md

## Before you open a PR

- Before opening or pushing, run every generator checked by CI and commit its output: Gonvex codegen, `agent-api.ndjson`, i18n and other artifacts where present. On this branch, `pnpm --filter @gonvex/docs typecheck` regenerates docs metadata; verify other commands against the relevant `package.json` and CI.
- Resolve generated-file conflicts by rerunning generators on the merged source; never hand-merge generated output.
- Never add a runtime import cycle. Keep imports one-way when splitting files; compare runtime import cycles with the PR base using the repo's cycle tool (e.g. madge/dpdm) before opening or pushing.

Source: 2026-10-18 code-quality comparison F8 (client stale generators: 35/51 first-CI failures, 69%); F13 (client #1398 split: runtime cycles 6 → 64).

## Pull requests and deployment

- Branch from `origin/main` and target `main` for Rust runtime and SDK changes. The npm `staging` tag and `runtime-image/staging` deployment log remain separate from source branches. Never target `production` with a PR.
- Keep `production` a fast-forward of the approved `main` commit. Do not create a production merge commit; both branches must identify the same release SHA after promotion.
- Include clearly labeled before and after screenshots in the PR description for UI changes.
- Open ready-for-review PRs. An agent that did not write the change reviews every PR against this file, the docs it names and the code. Once its findings are resolved and required CI is green, merge without waiting for a person.
- UI scope comes only from the complete changed-file diff through `.github/scripts/ui-diff-classifier.cjs`, including rename originals. Tests, docs, workflows, server, bridge, backend and Rust skip UI labels and browser evidence.
- UI PRs also need a real-browser check of the current head. Record it in the PR body as three lines: `Browser-tested: yes`, `Tested head: <sha>` and `Media: <https links to the screenshots>`. The reviewing agent looks at the captures. Every push needs a fresh check. The lines do not count on a PR from a fork: push its branch to this repository first.
- Trusted automation sets UI labels and the `UI merge policy` status from the diff and those lines; agents never set them by hand. Preserve explicit holds, product-fit flags and drafts; never bypass required protection. Deployment still requires authorization.
- Change the rules in this file only when the owner directs it.
- Verify CI and the exact healthy dev deployment before promoting production. Follow the release checks in `scripts/release-gates.mjs` and the ordered rollout in `scripts/deploy-coolify.mjs`.

## Error triage

- Resolve confirmed, deployed fixes and preserve their event history. Do not delete groups to clear the inbox.
- New accepted occurrences reopen resolved groups as regressions. Ignore only intentional noise.
- Whagons application functions belong in the client repository's `gonvex/` directory, not this runtime framework.

## Schema and relationships

Read `apps/docs/content/docs/schema.mdx` and `reference-integrity.mdx` beside it before changing schema behavior.
Keep one authoritative fact; derived copies need a concrete access path, maintenance owner and rebuild path.
Gonvex owns generic discovery, enforcement and diagnostics. Application names, domain semantics and declarations stay in the application.
Prefer simple native SQL constraints; shared transactional runtime validation is also valid. Cover target changes/deletes, concurrency, atomicity and JSON/polymorphic references; metadata or an offline audit is not enforcement. Avoid scattered Reducer checks and expensive generated SQL.
Discover from actual FKs and explicit metadata. ID-like names produce warnings, never invented targets or policies. Design/cost findings are advisory deltas with locations and actionable explanations; genuine integrity failures remain errors. Do not use arbitrary object limits or one complexity score.
Versioned migrations are the current authoring source. A declarative schema compiler generating storage/migrations/types is the target, not an existing capability. Keep bounded application repairs separate from framework redesign.
