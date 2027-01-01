'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

const wc = require('../workflow_control.js');

const SHA_A = 'a'.repeat(40);
const SHA_B = 'b'.repeat(40);
const PATHS_FILE = path.resolve(__dirname, '../../../.github/ci-paths.json');

const E2E_CFG = {
  command: '/e2e',
  label: 'E2E CI',
  runLinkLabel: 'E2E run',
  targets: ['cuda_classic', 'cuda_tent', 'store_rs', 'rocm', 'ascend', 'xpu', 'xpu_model', 'hygon'],
  defaultTargets: ['cuda_classic', 'cuda_tent', 'rocm', 'ascend', 'xpu'],
  aliases: {
    cuda: ['cuda_classic', 'cuda_tent'],
    classic: ['cuda_classic'],
    tent: ['cuda_tent'],
    hcu: ['hygon'],
  },
  labelGroups: {
    cuda: ['cuda_classic', 'cuda_tent'],
  },
  defaultMode: 'all',
  allowSubset: true,
  usageExample: '`/e2e cuda`',
  helpText: 'E2E HELP TEXT',
};

const CI_CFG = {
  command: '/ci',
  label: 'Heavy CI',
  runLinkLabel: 'CI run',
  statusContext: 'Heavy CI',
  targets: ['src', 'tent', 'store_rs', 'kvcs'],
  defaultMode: 'paths',
  pathsFile: PATHS_FILE,
  allowSubset: false,
  usageExample: '`/ci` or `/ci all`.',
};

function makeHarness({
  body = '/e2e cuda',
  permission = 'write',
  prState = 'open',
  baseRef = 'main',
  headSha = SHA_A,
  secondHeadSha = headSha,
  files = [{ filename: 'mooncake-store/src/master.cpp' }],
  statuses = [],
  checkRuns = [],
  failCheckRuns = false,
  jobs = [],
  failComment = false,
  eventName = 'issue_comment',
  runId = 100,
} = {}) {
  const comments = [];
  const createdStatuses = [];
  const outputs = {};
  const failed = [];
  const warnings = [];
  let pullsGetCalls = 0;

  const github = {
    rest: {
      repos: {
        getCollaboratorPermissionLevel: async () => ({
          data: { permission, user: { permissions: { push: permission === 'write' } } },
        }),
        createCommitStatus: async (params) => {
          createdStatuses.push(params);
        },
        listCommitStatusesForRef: 'listCommitStatusesForRef',
        getCommit: async () => ({ data: { sha: headSha } }),
      },
      checks: {
        listForRef: 'checks.listForRef',
      },
      pulls: {
        get: async () => {
          pullsGetCalls += 1;
          const sha = pullsGetCalls >= 2 ? secondHeadSha : headSha;
          return {
            data: {
              number: 42,
              state: prState,
              base: { ref: baseRef },
              head: { sha },
              changed_files: files.length,
            },
          };
        },
        listFiles: 'listFiles',
      },
      issues: {
        createComment: async ({ body: msg }) => {
          if (failComment) throw new Error('403 Forbidden');
          comments.push(msg);
        },
      },
      actions: {
        listJobsForWorkflowRun: 'listJobsForWorkflowRun',
      },
    },
    paginate: Object.assign(
      async (endpoint) => {
        if (endpoint === 'listFiles') return files;
        if (endpoint === 'listJobsForWorkflowRun') return jobs;
        if (endpoint === 'checks.listForRef') {
          if (failCheckRuns) throw new Error('500 API error');
          return checkRuns;
        }
        throw new Error(`Unexpected paginate endpoint: ${endpoint}`);
      },
      {
        iterator: async function* (endpoint) {
          if (endpoint === 'listCommitStatusesForRef') {
            yield { data: statuses };
            return;
          }
          throw new Error(`Unexpected iterator endpoint: ${endpoint}`);
        },
      }
    ),
  };

  const context = {
    serverUrl: 'https://github.com',
    repo: { owner: 'kvcache-ai', repo: 'Mooncake' },
    runId,
    sha: headSha,
    eventName,
    issue: { number: 42 },
    payload: {
      comment: {
        body,
        user: { login: 'maintainer', type: 'User' },
      },
    },
  };

  const core = {
    setOutput: (k, v) => {
      outputs[k] = v;
    },
    setFailed: (msg) => {
      failed.push(msg);
    },
    warning: (msg) => {
      warnings.push(msg);
    },
    info: () => {},
    summary: {
      addHeading() {
        return this;
      },
      addList() {
        return this;
      },
      addRaw() {
        return this;
      },
      async write() {},
    },
  };

  return { github, context, core, comments, createdStatuses, outputs, failed, warnings };
}

test('parseTargets handles defaults, aliases, opt-in targets, canonical labels, and errors', () => {
  const def = wc.parseTargets('', E2E_CFG.targets, E2E_CFG);
  assert.equal(def.label, 'cuda,rocm,ascend,xpu');
  assert.deepEqual(def.flags, {
    cuda_classic: true,
    cuda_tent: true,
    store_rs: false,
    rocm: true,
    ascend: true,
    xpu: true,
    xpu_model: false,
    hygon: false,
  });

  const cudaParts = wc.parseTargets('cuda-tent, cuda-classic', E2E_CFG.targets, E2E_CFG);
  assert.equal(cudaParts.label, 'cuda');
  assert.equal(cudaParts.flags.cuda_classic, true);
  assert.equal(cudaParts.flags.cuda_tent, true);

  const extra = wc.parseTargets('hcu store_rs xpu-model tent', E2E_CFG.targets, E2E_CFG);
  assert.equal(extra.label, 'cuda-tent,store-rs,xpu-model,hygon');
  assert.equal(extra.flags.cuda_classic, false);
  assert.equal(extra.flags.cuda_tent, true);
  assert.equal(extra.flags.store_rs, true);
  assert.equal(extra.flags.xpu_model, true);
  assert.equal(extra.flags.hygon, true);

  assert.throws(() => wc.parseTargets(' , ', E2E_CFG.targets, E2E_CFG), /No targets specified/);
  assert.throws(() => wc.parseTargets('@who', E2E_CFG.targets, E2E_CFG), /`@who`/);
});

test('handleCommentRequest enforces permissions, single-line feedback, help, and TOCTOU', async () => {
  process.env.GITHUB_RUN_ATTEMPT = '1';

  // Non-writer single-line command gets rejected with notice.
  let h = makeHarness({ body: '/e2e cuda', permission: 'read' });
  await wc.handleCommentRequest(h, E2E_CFG);
  assert.equal(h.outputs.accepted, undefined);
  assert.match(h.comments[0], /Write, Maintain, or Admin/);

  // Non-writer multiline prose stays silent.
  h = makeHarness({ body: '/e2e cuda\nextra line', permission: 'read' });
  await wc.handleCommentRequest(h, E2E_CFG);
  assert.equal(h.comments.length, 0);

  // Writer multiline gets single-line hint.
  h = makeHarness({ body: '/e2e cuda\nextra line', permission: 'write' });
  await wc.handleCommentRequest(h, E2E_CFG);
  assert.equal(h.outputs.accepted, undefined);
  assert.match(h.comments[0], /single line/);

  // Writer /e2e help replies with help text without triggering.
  h = makeHarness({ body: '/e2e help', permission: 'write' });
  await wc.handleCommentRequest(h, E2E_CFG);
  assert.equal(h.outputs.accepted, undefined);
  assert.equal(h.comments[0], 'E2E HELP TEXT');

  // TOCTOU head change rejects before emitting or setting status.
  h = makeHarness({ body: '/ci', headSha: SHA_A, secondHeadSha: SHA_B });
  await wc.handleCommentRequest(h, CI_CFG);
  assert.equal(h.outputs.accepted, undefined);
  assert.equal(h.createdStatuses.length, 0);
  assert.match(h.comments[0], /PR changed/);

  // Acceptance comment failure must not leave an orphaned pending status (#6166).
  h = makeHarness({ body: '/ci', failComment: true });
  await assert.rejects(() => wc.handleCommentRequest(h, CI_CFG), /403/);
  assert.equal(h.createdStatuses.length, 0);

  // Docs-only /ci marks Heavy CI green immediately without running heavy jobs.
  h = makeHarness({ body: '/ci', files: [{ filename: 'docs/index.md' }] });
  await wc.handleCommentRequest(h, CI_CFG);
  assert.equal(h.outputs.accepted, undefined);
  assert.equal(h.createdStatuses[0].state, 'success');
});

test('/ci selects the KVCS disk test for adapter and Compose changes', async () => {
  for (const [filename, targets] of [
    ['mooncake-store/src/storage/distributed/kvcs/kvcs_capi_driver.cpp', 'src,kvcs'],
    ['mooncake-store/src/storage_backend.cpp', 'src,kvcs'],
    ['mooncake-store/include/config/distributed_storage_config.h', 'src,kvcs'],
    ['scripts/ci/kvcs/compose.yaml', 'kvcs'],
    ['mooncake-pg/CMakeLists.txt', 'src'],
  ]) {
    const h = makeHarness({ body: '/ci', files: [{ filename }] });
    await wc.handleCommentRequest(h, CI_CFG);
    assert.equal(h.outputs.targets, targets, filename);
  }
});

test('handleCommentReport fences stale runs and merges jobs across Re-run failed jobs attempts', async () => {
  process.env.HEAD_SHA = SHA_A;
  process.env.PR_NUMBER = '42';
  process.env.TARGETS = 'cuda';
  process.env.RESULT = 'failure';
  process.env.GITHUB_RUN_ATTEMPT = '2';

  // Fenced out when a different run owns the commit status.
  let h = makeHarness({
    runId: 100,
    statuses: [
      {
        context: 'Heavy CI',
        target_url: 'https://github.com/kvcache-ai/Mooncake/actions/runs/999/attempts/1',
      },
    ],
  });
  await wc.handleCommentReport(h, CI_CFG);
  assert.equal(h.createdStatuses.length, 0);
  assert.equal(h.comments.length, 0);

  // Re-run failed jobs (attempt 2) merges attempt 1 passed jobs + attempt 2 retried jobs,
  // ignores attempt 3, and omits E2E Gate from top Failed jobs when real jobs failed.
  h = makeHarness({
    runId: 100,
    jobs: [
      {
        id: 1,
        name: 'request',
        run_attempt: 1,
        conclusion: 'success',
        html_url: 'https://example/1',
      },
      {
        id: 2,
        name: 'e2e / build-wheel-cu13',
        run_attempt: 1,
        conclusion: 'success',
        html_url: 'https://example/2',
        started_at: '2026-12-08T00:00:00Z',
        completed_at: '2026-12-08T00:10:00Z',
      },
      {
        id: 3,
        name: 'e2e / integration-test',
        run_attempt: 1,
        conclusion: 'failure',
        html_url: 'https://example/3',
      },
      {
        id: 4,
        name: 'e2e / integration-test',
        run_attempt: 2,
        conclusion: 'startup_failure',
        html_url: 'https://example/4',
        steps: [{ name: 'trigger `tone`', conclusion: 'failure' }],
        started_at: '2026-12-08T00:11:00Z',
        completed_at: '2026-12-08T00:12:00Z',
      },
      {
        id: 5,
        name: 'e2e / E2E Gate',
        run_attempt: 2,
        conclusion: 'failure',
        html_url: 'https://example/5',
      },
      {
        id: 6,
        name: 'e2e / integration-test',
        run_attempt: 3,
        conclusion: 'success',
        html_url: 'https://example/6',
      },
    ],
  });
  await wc.handleCommentReport(h, E2E_CFG);
  assert.equal(h.comments.length, 1);
  assert.match(h.comments[0], /#### Failed jobs \(1\)/);
  assert.match(h.comments[0], /e2e \/ integration-test.*https:\/\/example\/4/);
  assert.match(h.comments[0], /e2e \/ build-wheel-cu13.*✅ success/);
  assert.doesNotMatch(h.comments[0], /https:\/\/example\/6/);
});

test('planDispatch handles scheduled dedup, default targets, is_full_main, and dispatch concurrency', async () => {
  const planCfg = {
    ...E2E_CFG,
    scheduleCheckName: 'E2E Gate',
    scheduleGroup: 'e2e-ci-schedule',
    dispatchPrefix: 'e2e-ci',
    summaryHeading: 'E2E CI Dispatch',
  };

  // Schedule skips when the latest non-skipped/non-cancelled E2E Gate succeeded.
  let h = makeHarness({
    eventName: 'schedule',
    checkRuns: [
      { id: 1, app: { slug: 'github-actions' }, status: 'completed', conclusion: 'failure' },
      { id: 2, app: { slug: 'github-actions' }, status: 'completed', conclusion: 'success', html_url: 'https://example/2' },
      { id: 3, app: { slug: 'github-actions' }, status: 'completed', conclusion: 'skipped' },
    ],
  });
  await wc.planDispatch(h, planCfg);
  assert.equal(h.outputs.run, 'false');
  assert.equal(h.outputs.is_full_main, 'false');

  // Schedule runs defaultTargets when prior E2E Gate failed or check lookup errors.
  h = makeHarness({ eventName: 'schedule', failCheckRuns: true });
  await wc.planDispatch(h, planCfg);
  assert.equal(h.warnings.length, 1);
  assert.equal(h.outputs.run, 'true');
  assert.equal(h.outputs.is_full_main, 'true');
  assert.equal(h.outputs.targets, 'cuda,rocm,ascend,xpu');
  assert.equal(h.outputs.concurrency_group, 'e2e-ci-schedule');
  assert.equal(h.outputs.hygon, 'false');

  // Default main dispatch runs only defaultTargets and marks is_full_main=true.
  process.env.INPUT_TARGETS = '';
  process.env.INPUT_PR_NUMBER = '';
  process.env.INPUT_PR_SHA = '';
  h = makeHarness({ eventName: 'workflow_dispatch' });
  await wc.planDispatch(h, planCfg);
  assert.equal(h.failed.length, 0);
  assert.equal(h.outputs.run, 'true');
  assert.equal(h.outputs.is_full_main, 'true');
  assert.equal(h.outputs.checkout_sha, SHA_A);
  assert.equal(h.outputs.targets, 'cuda,rocm,ascend,xpu');
  assert.equal(h.outputs.concurrency_group, `e2e-ci-dispatch-${SHA_A}-cuda,rocm,ascend,xpu`);
  assert.equal(h.outputs.hygon, 'false');
  assert.equal(h.outputs.store_rs, 'false');
  assert.equal(h.outputs.xpu_model, 'false');

  // Partial main dispatch does not count as full main.
  process.env.INPUT_TARGETS = 'xpu';
  h = makeHarness({ eventName: 'workflow_dispatch' });
  await wc.planDispatch(h, planCfg);
  assert.equal(h.outputs.run, 'true');
  assert.equal(h.outputs.is_full_main, 'false');

  // Manual PR dispatch scopes concurrency group per PR + canonical targets and marks is_full_main=false.
  process.env.INPUT_TARGETS = 'xpu-model';
  process.env.INPUT_PR_NUMBER = '#42';
  process.env.INPUT_PR_SHA = '';
  h = makeHarness({ eventName: 'workflow_dispatch' });
  await wc.planDispatch(h, planCfg);
  assert.equal(h.failed.length, 0);
  assert.equal(h.outputs.is_full_main, 'false');
  assert.equal(h.outputs.checkout_sha, SHA_A);
  assert.equal(h.outputs.pr_number, '42');
  assert.equal(h.outputs.concurrency_group, 'e2e-ci-pr-42-xpu-model');
  assert.equal(h.outputs.xpu_model, 'true');
  assert.equal(h.outputs.cuda_classic, 'false');

  // Mismatched pr_sha fails without emitting checkout_sha.
  process.env.INPUT_TARGETS = 'cuda';
  process.env.INPUT_PR_NUMBER = '42';
  process.env.INPUT_PR_SHA = SHA_B;
  h = makeHarness({ eventName: 'workflow_dispatch', headSha: SHA_A });
  await wc.planDispatch(h, planCfg);
  assert.match(h.failed[0], /does not match pr_sha/);
  assert.equal(h.outputs.checkout_sha, undefined);
});
