const test = require('node:test');
const assert = require('node:assert/strict');
const { applyUiPolicy, classifyGonvexDiff, reconcileBrowserLabels, reconcileUiMergeStatus } = require('./pr-ui-policy.cjs');
function fixture(files, changes = {}) {
  const pr = { number: 7, state: 'open', draft: false, base: { ref: 'main', sha: 'base', repo: { full_name: 'x/r' } }, head: { sha: 'head', repo: { full_name: 'x/r' } }, body: 'Browser-tested: no', user: { login: 'agent' }, changed_files: files.length, labels: ['needs-review', 'needs-browser-test'].map(name => ({name})), ...changes };
  const removed = [], added = [], comments = [], statuses = [];
  const github = { paginate: async endpoint => endpoint === 'files' ? files : endpoint === 'pulls' ? [pr] : [], rest: {
    pulls: { listFiles: 'files', listReviews: 'reviews', list: 'pulls', get: async () => ({data: pr}) },
    repos: { listCommitStatusesForRef: 'statuses', createCommitStatus: async status => statuses.push(status) },
    issues: { listComments: 'comments', removeLabel: async label => removed.push(label.name), addLabels: async labels => added.push(...labels.labels), createComment: async comment => comments.push(comment.body), getLabel: async () => ({}) }
  }};
  return { github, context: { repo: { owner:'x', repo:'r' }, payload: { pull_request: pr }, runId: 1 }, pr, removed, added, comments, statuses };
}
test('backend diff removes false UI labels with provenance and passes UI policy', async () => {
  const f = fixture([{filename:'src/backend/api.ts'}]);
  await reconcileBrowserLabels(f); await reconcileUiMergeStatus(f);
  assert.deepEqual(f.removed,['needs-review','needs-browser-test']); assert.equal(f.added.length,0);
  assert.match(f.comments[0], /Diff-only UI policy.*head head/);
  assert.equal(f.statuses[0].state,'success'); assert.equal(f.statuses[0].context,'UI merge policy / main');
});
test('retired branch events leave labels and status untouched', async () => {
  const f = fixture([{filename:'backend/api.ts'}], {base:{ref:'staging',sha:'base'}});
  await reconcileBrowserLabels(f);
  await reconcileUiMergeStatus(f);
  assert.deepEqual(f.removed, []);
  assert.deepEqual(f.added, []);
  assert.deepEqual(f.statuses, []);
});
const uiFile = [{filename:'apps/dashboard/src/pages/Task.tsx'}];
const repo = {full_name:'x/r'};
const evidence = 'Browser-tested: yes\r\nTested head: abcdef1\r\nMedia: https://pageup.whagons.com/f/1/after.png';
test('a UI PR passes and loses the browser label once its body proves a check of the current head', async () => {
  const f = fixture(uiFile, {head:{sha:'abcdef1234',repo}, body:evidence});
  await reconcileBrowserLabels(f); await reconcileUiMergeStatus(f);
  assert.deepEqual(f.removed,['needs-browser-test']); assert.deepEqual(f.added,[]);
  assert.equal(f.statuses[0].state,'success');
});
test('a UI PR stays pending and labelled without complete evidence for the current head', async () => {
  const head = {sha:'abcdef1234',repo};
  for (const changes of [
    {head, body:'Browser-tested: no'},
    {head, body:evidence.replace('yes','no')},
    {head, body:evidence.replace(/\r\nTested head: .*/,'')},
    {head, body:evidence.replace(/https.*/,'none')},
    {head:{sha:'9999999999',repo}, body:evidence},
    {head:{sha:'abcdef1234',repo:{full_name:'fork/r'}}, body:evidence},
    {head:{sha:'abcdef1234',repo:null}, body:evidence},
  ]) {
    const f = fixture(uiFile, {...changes, labels:[]});
    await reconcileBrowserLabels(f); await reconcileUiMergeStatus(f);
    assert.deepEqual(f.added,['needs-browser-test'],changes.body); assert.equal(f.statuses[0].state,'pending',changes.body);
  }
});
test('an open change request still blocks a UI PR with browser evidence', async () => {
  const f = fixture(uiFile, {head:{sha:'abcdef1234',repo}, body:evidence});
  const paginate = f.github.paginate;
  f.github.paginate = async endpoint => endpoint === 'reviews' ? [{user:{login:'desarso'},state:'CHANGES_REQUESTED'}] : paginate(endpoint);
  await reconcileUiMergeStatus(f); assert.equal(f.statuses[0].state,'pending');
});
test('incomplete diff and stale events do not remove any labels', async () => {
  const f = fixture([{filename:'backend/api.ts'}], {changed_files:2});
  await assert.rejects(reconcileBrowserLabels(f), /complete changed-file diff unavailable/);
  assert.deepEqual(f.removed,[]);
  const stale = fixture([{filename:'backend/api.ts'}]);
  stale.github.rest.pulls.get = async () => ({data:{...stale.pr,head:{sha:'changed'}}});
  await assert.rejects(reconcileBrowserLabels(stale), /PR changed/); assert.deepEqual(stale.removed,[]);
});
test('holds, drafts and protected PRs keep labels untouched', async () => {
  for (const changes of [{draft:true},{number:1072},{number:1406},{labels:[{name:'hold'},{name:'needs-review'}]}]) {
    const f=fixture([{filename:'backend/api.ts'}],changes); await reconcileBrowserLabels(f); assert.deepEqual(f.removed,[]); assert.deepEqual(f.added,[]);
  }
});

test('existing structured product flags and review-app blockers survive non-UI classification', async () => {
  for (const signal of ['flag', 'review', 'app']) {
    const f = fixture([{filename:'backend/api.ts'}]);
    f.github.paginate = async endpoint => endpoint === 'files' ? [{filename:'backend/api.ts'}] : endpoint === 'pulls' ? [f.pr] : endpoint === 'comments' && signal === 'flag' ? [{user:{login:'whagons-ai-review-codex[bot]'},body:'<!-- whagons-product-fit-flag v1 id=purpose state=open -->'}] : endpoint === 'reviews' && signal === 'review' ? [{user:{login:'desarso'},state:'CHANGES_REQUESTED'}] : endpoint === 'statuses' && signal === 'app' ? [{context:'UI merge policy / main',state:'pending',target_url:'https://review.whagons.com/?pr=7',description:'Open product-fit flag'}] : [];
    await reconcileUiMergeStatus(f); assert.equal(f.statuses[0].state,'pending',signal);
  }
});

test('only the dashboard is rendered UI; SDK packages, runtime and docs are not', () => {
  for (const filename of ['apps/dashboard/src/App.tsx', 'apps/dashboard/src/styles/main.css']) assert.equal(classifyGonvexDiff([filename]).isUi, true, filename);
  for (const filename of ['packages/react/src/index.tsx', 'packages/client/src/components/Thing.tsx', 'apps/docs/src/app/page.tsx', 'apps/query-cache-test/src/App.tsx', 'rust/crates/runtime/src/control.rs'])
    assert.equal(classifyGonvexDiff([filename]).isUi, false, filename);
  assert.equal(classifyGonvexDiff({ files: ['packages/react/src/index.tsx'], expectedCount: 2 }).classification, 'unknown');
});

test('an SDK-only diff passes the UI merge policy', async () => {
  const f = fixture([{filename:'packages/react/src/index.tsx'}, {filename:'rust/crates/runtime/src/control.rs'}]);
  await reconcileBrowserLabels(f); await reconcileUiMergeStatus(f);
  assert.equal(f.statuses[0].state, 'success');
});

const sha = 'a'.repeat(40);
const event = (f, changes = {}) => ({ github: f.github, context: { repo: f.context.repo, runId: 1, eventName: 'workflow_run', payload: { workflow_run: { event: 'pull_request', head_sha: sha, pull_requests: [], ...changes } } } });
test('a PR event reaches the policy through workflow_run and sets the final status', async () => {
  const f = fixture([{filename:'src/backend/api.ts'}], {head:{sha,repo}});
  await applyUiPolicy(event(f));
  assert.deepEqual(f.statuses.map(status => [status.sha, status.state]), [[sha,'pending'],[sha,'success']]);
  assert.deepEqual(f.removed,['needs-review','needs-browser-test']);
});
test('a fork PR is classified but its own body never proves a browser check', async () => {
  const f = fixture(uiFile, {head:{sha,repo:{full_name:'fork/r'}}, body:evidence.replace('abcdef1', sha), labels:[]});
  await applyUiPolicy(event(f));
  assert.deepEqual(f.statuses.map(status => status.state), ['pending','pending']); assert.deepEqual(f.added,['needs-browser-test']);
});
test('stale heads, drafts and non-PR events set no status', async () => {
  const f = fixture([{filename:'src/backend/api.ts'}], {head:{sha,repo}});
  await applyUiPolicy(event(f, {head_sha:'b'.repeat(40)}));
  await assert.rejects(applyUiPolicy(event(f, {event:'push'})), /Unexpected event/);
  await assert.rejects(applyUiPolicy(event(f, {head_sha:'main'})), /Unexpected event/);
  assert.deepEqual(f.statuses,[]);
  const draft = fixture([{filename:'src/backend/api.ts'}], {head:{sha,repo}, draft:true});
  await applyUiPolicy(event(draft)); assert.deepEqual(draft.statuses,[]);
});
test('a manual run takes a PR number and nothing else', async () => {
  const f = fixture([{filename:'src/backend/api.ts'}], {head:{sha,repo}});
  const dispatch = { github: f.github, context: { ...f.context, eventName: 'workflow_dispatch', payload: {} } };
  await applyUiPolicy({ ...dispatch, prNumber: '7' }); assert.equal(f.statuses.at(-1).state,'success');
  await assert.rejects(applyUiPolicy({ ...dispatch, prNumber: '7; x' }), /Invalid PR number/);
});
test('the policy workflow has no event that runs a PR version with a write token', () => {
  const read = name => require('node:fs').readFileSync(require('node:path').join(__dirname, '../.github/workflows', name), 'utf8');
  const policy = read('pr-ui-policy.yml'), trigger = read('pr-ui-policy-trigger.yml');
  assert.doesNotMatch(policy, /^ {2}pull_request(?:_target)?:/m); assert.match(policy, /ref: \$\{\{ github\.event\.repository\.default_branch \}\}/);
  assert.equal(policy.match(/workflows: \[(.+)\]/)[1], trigger.match(/^name: (.+)$/m)[1]);
  assert.match(trigger, /^permissions: \{\}$/m); assert.doesNotMatch(trigger, /secrets\.|uses:/);
});
