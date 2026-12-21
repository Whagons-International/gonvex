# Whagons release compatibility gate

Compatibility runs in the private `Whagons-International/whagons5-client` repository. It checks out an explicit Gonvex commit and runs against isolated runner services. Public Gonvex workflows cannot call private reusable workflows, so there is no cross-repository `uses` call here.

The client runs the suite against an exact production candidate on
`release-candidate/<full-client-sha>`. To verify a specific Gonvex commit
against that candidate, use the private workflow with both full SHAs.
The candidate branch, its tip and `candidate_sha` must agree.

```sh
gh workflow run release-compatibility.yml --repo Whagons-International/whagons5-client \
  --ref "release-candidate/$CLIENT_SHA" -f candidate_sha="$CLIENT_SHA" \
  -f client_ref="$CLIENT_SHA" -f gonvex_ref="$GONVEX_SHA"
```

With no explicit framework SHA, the client uses `compatibility/gonvex-e2e-runtime-ref`,
then `compatibility/gonvex-runtime-ref`, then its `GONVEX_COMPAT_REF` variable.
Each run uses an isolated Firebase Auth Emulator. Reports record both source revisions, mobile commits, SDK versions, and live scenario outcomes.

The canonical coverage and setup guide is `apps/docs/content/docs/internal/release-compatibility-ci.md` in the client repository. The client owns the support policy, inventories, bridge, and tests. Full mobile UI and Coolify rollout tests remain separate.

Production promotion remains fail-closed: `scripts/release-gates.mjs` still requires successful `Whagons compatibility` evidence on the exact Gonvex candidate. Private CI execution alone does not publish that public check. A dedicated, narrowly scoped cross-repository result publisher must be configured before that production gate can pass. Do not remove the gate or substitute a workflow dispatch acknowledgment for a passing test result.
