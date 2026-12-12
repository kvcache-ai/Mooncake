'use strict';

// Generic trusted controller helpers for PR comment triggers and scheduled /
// manual workflow dispatch planning (requires Node 22+ / actions/github-script@v8).
// Workflow-specific definitions live in the caller YAML.

const fs = require('node:fs');
const path = require('node:path');

const SHA_RE = /^[0-9a-f]{40}$/;
const FAILURE_STATES = new Set(['failure', 'timed_out', 'startup_failure']);

const runPrefix = (ctx) =>
  `${ctx.serverUrl}/${ctx.repo.owner}/${ctx.repo.repo}/actions/runs/${ctx.runId}`;
const runUrl = (ctx) => `${runPrefix(ctx)}/attempts/${process.env.GITHUB_RUN_ATTEMPT}`;
const emit = (core, out) =>
  Object.entries(out).forEach(([k, v]) => core.setOutput(k, String(v)));

async function hasWriteAccess(github, ctx, username) {
  try {
    const { data } = await github.rest.repos.getCollaboratorPermissionLevel({
      ...ctx.repo,
      username,
    });
    return (
      data.user?.permissions?.push === true ||
      ['write', 'maintain', 'admin'].includes(data.permission)
    );
  } catch (err) {
    if (err.status === 404) return false;
    throw err;
  }
}

function formatTargetLabel(chosen, allowed, labelGroups = {}) {
  const rem = new Set(chosen);
  const groupEntries = Object.entries(labelGroups);
  const parts = [];
  for (const t of allowed) {
    if (!rem.has(t)) continue;
    const grp = groupEntries.find(
      ([, members]) => members[0] === t && members.every((m) => rem.has(m))
    );
    if (grp) {
      parts.push(grp[0]);
      grp[1].forEach((m) => rem.delete(m));
    } else {
      parts.push(t.replace(/_/g, '-'));
      rem.delete(t);
    }
  }
  return parts.join(',');
}

function parseTargets(raw, allowed, { aliases = {}, defaultTargets = allowed, labelGroups = {} } = {}) {
  const validNames = [
    ...new Set([...Object.keys(labelGroups), ...allowed.map((t) => t.replace(/_/g, '-')), 'all']),
  ];
  const validHint = `Valid targets: ${validNames.map((n) => `\`${n}\``).join(', ')}.`;
  const trimmed = (raw || '').trim();
  const tokens = trimmed
    ? trimmed.replace(/,/g, ' ').trim().toLowerCase().split(/\s+/).filter(Boolean)
    : ['all'];
  if (!tokens.length) {
    throw new Error(`No targets specified. ${validHint}`);
  }

  const allowedSet = new Set(allowed);
  const aliasMap = Object.fromEntries(
    Object.entries(aliases).map(([k, v]) => [k.toLowerCase().replace(/-/g, '_'), v])
  );
  const bad = [];
  const chosen = new Set();

  for (const rawTok of tokens) {
    const tok = rawTok.replace(/-/g, '_');
    if (tok === 'all') {
      defaultTargets.forEach((t) => chosen.add(t));
    } else if (Object.hasOwn(aliasMap, tok)) {
      aliasMap[tok].forEach((t) => chosen.add(t));
    } else if (allowedSet.has(tok)) {
      chosen.add(tok);
    } else if (!bad.includes(rawTok)) {
      bad.push(rawTok);
    }
  }
  if (bad.length) {
    throw new Error(`Unknown target(s): ${bad.map((t) => `\`${t}\``).join(', ')}. ${validHint}`);
  }

  return {
    flags: Object.fromEntries(allowed.map((t) => [t, chosen.has(t)])),
    label: formatTargetLabel(chosen, allowed, labelGroups),
  };
}

// Snapshot an open PR head SHA and re-verify it after optional async work (TOCTOU).
async function pinOpenPr(github, ctx, pull_number, { allowedBases, prepare } = {}) {
  const { data: pr } = await github.rest.pulls.get({ ...ctx.repo, pull_number });
  const base = pr.base.ref;
  const baseOk =
    !allowedBases ||
    allowedBases.some((r) => (r.endsWith('/') ? base.startsWith(r) : base === r));
  if (pr.state !== 'open' || !baseOk) return { error: 'unsupported_pr', pr };

  const sha = pr.head.sha;
  if (!SHA_RE.test(sha)) throw new Error('Expected an immutable head commit SHA');

  const prepared = prepare ? await prepare(pr) : undefined;
  const { data: cur } = await github.rest.pulls.get({ ...ctx.repo, pull_number });
  if (cur.state !== 'open' || cur.head.sha !== sha || cur.base.ref !== base) {
    return { error: 'changed', pr };
  }
  return { sha, pr, prepared };
}

async function classifyPrFiles(github, ctx, pr, { pathsFile, targets }) {
  const filters = JSON.parse(fs.readFileSync(pathsFile, 'utf8'));
  const files = await github.paginate(github.rest.pulls.listFiles, {
    ...ctx.repo,
    pull_number: pr.number,
    per_page: 100,
  });
  // The pull-files API caps at 3,000 files; fall back to all groups on truncation.
  if (files.length >= 3000 || files.length !== pr.changed_files) {
    return Object.fromEntries(targets.map((t) => [t, true]));
  }
  const paths = files.flatMap((f) => [f.filename, f.previous_filename].filter(Boolean));
  return Object.fromEntries(
    targets.map((t) => [
      t,
      paths.some((p) => filters[t].some((pat) => path.posix.matchesGlob(p, pat))),
    ])
  );
}

async function handleCommentRequest({ github, context: ctx, core }, cfg) {
  const body = (ctx.payload.comment.body || '').trim();
  if (!body) return;
  const hasNewline = /[\r\n]/.test(body);
  const firstLine = body.split(/[\r\n]/, 1)[0].trim();
  const [cmd, ...rest] = firstLine.split(/\s+/);
  if (cmd.toLowerCase() !== cfg.command.toLowerCase()) return;

  const isHelp =
    cfg.allowSubset && rest.length === 1 && ['help', '?'].includes(rest[0].toLowerCase());
  const isAll = rest.length === 1 && rest[0].toLowerCase() === 'all';
  if (!hasNewline && !cfg.allowSubset && rest.length > 0 && !isAll) return;

  const issue_number = ctx.issue.number;
  const reply = (msg) => github.rest.issues.createComment({ ...ctx.repo, issue_number, body: msg });
  const setStatus = (sha, state, description) =>
    github.rest.repos.createCommitStatus({
      ...ctx.repo,
      sha,
      context: cfg.statusContext,
      state,
      description,
      target_url: runUrl(ctx),
    });

  if (!(await hasWriteAccess(github, ctx, ctx.payload.comment.user.login))) {
    if (hasNewline) return;
    const note = cfg.unauthorizedNote ? ` ${cfg.unauthorizedNote}` : '';
    return reply(`${cfg.label} commands require repository Write, Maintain, or Admin permission.${note}`);
  }

  if (hasNewline) {
    return reply(
      `${cfg.label} commands must be posted on a single line.` +
        `${cfg.usageExample ? ` Example: ${cfg.usageExample}` : ''}`
    );
  }

  if (isHelp) {
    if (cfg.helpText) return reply(cfg.helpText);
    const names = [
      ...new Set([
        ...Object.keys(cfg.labelGroups || {}),
        ...cfg.targets.map((t) => t.replace(/_/g, '-')),
        'all',
      ]),
    ];
    return reply(
      `${cfg.label} targets: ${names.map((n) => `\`${n}\``).join(', ')}.` +
        `${cfg.usageExample ? ` Example: ${cfg.usageExample}` : ''}`
    );
  }

  let parsed = null;
  if (cfg.allowSubset) {
    try {
      parsed = parseTargets(rest.join(' '), cfg.targets, cfg);
    } catch (err) {
      return reply(`${err.message}${cfg.usageExample ? ` Example: ${cfg.usageExample}` : ''}`);
    }
  }

  const allowedBases = cfg.allowedBases || ['main', 'release/'];
  const pinned = await pinOpenPr(github, ctx, issue_number, {
    allowedBases,
    prepare: async (pr) => {
      if (parsed) return parsed;
      if (isAll || cfg.defaultMode !== 'paths') {
        const chosen = cfg.defaultTargets || cfg.targets;
        const chosenSet = new Set(chosen);
        return {
          flags: Object.fromEntries(cfg.targets.map((t) => [t, chosenSet.has(t)])),
          label: cfg.labelGroups
            ? formatTargetLabel(chosenSet, cfg.targets, cfg.labelGroups)
            : cfg.targets.filter((t) => chosenSet.has(t)).join(','),
        };
      }
      const flags = await classifyPrFiles(github, ctx, pr, cfg);
      return { flags, label: cfg.targets.filter((t) => flags[t]).join(',') };
    },
  });

  if (pinned.error === 'unsupported_pr') {
    const bases = allowedBases.map((b) => (b.endsWith('/') ? `${b}**` : b)).join(' or ');
    return reply(`${cfg.label} only supports open PRs targeting ${bases}.`);
  }
  if (pinned.error === 'changed') {
    return reply(`The PR changed while preparing ${cfg.label}. Please send the command again.`);
  }

  const { sha, prepared: sel } = pinned;
  const link = `[${cfg.runLinkLabel || 'CI run'}](${runUrl(ctx)})`;
  if (!cfg.targets.some((t) => sel.flags[t])) {
    if (cfg.statusContext) await setStatus(sha, 'success', 'No relevant paths changed');
    const note = cfg.statusContext ? `, marked \`${cfg.statusContext}\` as **success**` : '';
    return reply(`Accepted \`${body}\` for \`${sha}\`: no relevant paths changed${note}. ${link}.`);
  }

  // Post acceptance comment before setting pending status so comment failure
  // cannot leave an orphaned pending status behind.
  const targetNote = sel.label ? ` (targets: \`${sel.label}\`)` : '';
  await reply(
    `Accepted \`${body}\` for \`${sha}\`${targetNote}. ${link}. ${cfg.label} on a new commit requires a new writer command.`
  );
  if (cfg.statusContext) {
    await setStatus(sha, 'pending', `${cfg.label} requested by a repository writer`);
  }
  emit(core, { accepted: true, number: issue_number, sha, targets: sel.label, ...sel.flags });
}

function formatDuration(startedAt, completedAt) {
  if (!startedAt || !completedAt) return '-';
  const sec = Math.max(0, Math.round((Date.parse(completedAt) - Date.parse(startedAt)) / 1000));
  if (!Number.isFinite(sec)) return '-';
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = sec % 60;
  if (h > 0) return `${h}h ${m}m`;
  return m > 0 ? `${m}m ${s}s` : `${s}s`;
}

// Merge latest job execution up to `attempt` per job name so "Re-run failed jobs"
// preserves jobs that already succeeded in earlier attempts.
function mergeJobsUpToAttempt(jobs, attempt) {
  const latestByName = new Map();
  for (const job of jobs) {
    const jobAttempt = Number(job.run_attempt || 1);
    if (jobAttempt > attempt) continue;
    const prev = latestByName.get(job.name);
    const prevAttempt = prev ? Number(prev.run_attempt || 1) : 0;
    if (!prev || jobAttempt > prevAttempt || (jobAttempt === prevAttempt && job.id > prev.id)) {
      latestByName.set(job.name, job);
    }
  }
  return [...latestByName.values()];
}

const escapeMdLink = (s) => String(s).replace(/([|\\[\]])/g, '\\$1');
const escapeCode = (s) => String(s).replace(/`/g, "'");

function formatJobReport(
  jobs,
  { link, excludeJobs = ['request', 'report'], gateJobs = ['CI Gate', 'E2E Gate'] }
) {
  const excluded = new Set(excludeJobs);
  const items = jobs.filter((j) => !excluded.has(j.name));
  if (!items.length) return '';

  const icon = {
    success: '✅',
    failure: '❌',
    timed_out: '⏱️',
    startup_failure: '❌',
    cancelled: '⚪',
    skipped: '⏭️',
  };
  const rank = { failure: 0, timed_out: 1, startup_failure: 1, cancelled: 2, success: 3, skipped: 4 };
  const stateOf = (j) => j.conclusion || j.status || 'unknown';
  items.sort((a, b) => (rank[stateOf(a)] ?? 9) - (rank[stateOf(b)] ?? 9) || a.name.localeCompare(b.name));

  const counts = { success: 0, failure: 0, cancelled: 0, skipped: 0, other: 0 };
  for (const j of items) {
    const st = stateOf(j);
    if (st === 'success') counts.success++;
    else if (FAILURE_STATES.has(st)) counts.failure++;
    else if (st === 'cancelled') counts.cancelled++;
    else if (st === 'skipped') counts.skipped++;
    else counts.other++;
  }

  const isGate = (name) => gateJobs.some((g) => name === g || name.endsWith(` / ${g}`));
  const allFailed = items.filter((j) => FAILURE_STATES.has(stateOf(j)));
  const nonGateFailed = allFailed.filter((j) => !isGate(j.name));
  const failed = nonGateFailed.length ? nonGateFailed : allFailed;
  const sections = [];

  if (failed.length) {
    const lines = failed.map((j) => {
      const step = (j.steps || []).find((s) => FAILURE_STATES.has(s.conclusion));
      const where = step ? ` — failed at \`${escapeCode(step.name)}\`` : '';
      const dur = formatDuration(j.started_at, j.completed_at);
      return `- ${icon[stateOf(j)] || '❌'} [${escapeMdLink(j.name)}](${j.html_url})${where} (${dur})`;
    });
    sections.push(
      `#### Failed jobs (${failed.length})\n${lines.join('\n')}\n\n` +
        `> Tip: use **Re-run failed jobs** on the ${link} page to retry only failed jobs.`
    );
  }

  const summaryParts = [
    counts.success && `${counts.success} passed`,
    counts.failure && `${counts.failure} failed`,
    counts.cancelled && `${counts.cancelled} cancelled`,
    counts.skipped && `${counts.skipped} skipped`,
    counts.other && `${counts.other} other`,
  ].filter(Boolean);
  const rows = items.map((j) => {
    const st = stateOf(j);
    const dur = st === 'skipped' ? '-' : formatDuration(j.started_at, j.completed_at);
    return `| [${escapeMdLink(j.name)}](${j.html_url}) | ${icon[st] || '❓'} ${st} | ${dur} |`;
  });
  sections.push(
    `<details>\n<summary>Job summary (${summaryParts.join(', ')})</summary>\n\n` +
      `| Job | Result | Duration |\n| --- | --- | --- |\n${rows.join('\n')}\n\n</details>`
  );

  return `\n\n${sections.join('\n\n')}`;
}

async function handleCommentReport({ github, context: ctx }, cfg) {
  const sha = process.env.HEAD_SHA || '';
  const issue_number = Number(process.env.PR_NUMBER);
  const result = process.env.RESULT || '';
  const targets = process.env.TARGETS || '';
  if (!SHA_RE.test(sha)) throw new Error('Expected the authorized commit SHA');

  const url = runUrl(ctx);
  const link = `[${cfg.runLinkLabel || 'CI run'}](${url})`;
  const title = targets ? `${cfg.label} (\`${targets}\`)` : cfg.label;
  const reply = (msg) => github.rest.issues.createComment({ ...ctx.repo, issue_number, body: msg });
  const setStatus = (state, description) =>
    github.rest.repos.createCommitStatus({
      ...ctx.repo,
      sha,
      context: cfg.statusContext,
      state,
      description,
      target_url: url,
    });

  const attempt = Number(process.env.GITHUB_RUN_ATTEMPT);
  if (cfg.statusContext) {
    // Fence out-of-order completions while allowing higher attempts ("Re-run failed jobs").
    const prefix = runPrefix(ctx);
    let latest = null;
    for await (const { data } of github.paginate.iterator(
      github.rest.repos.listCommitStatusesForRef,
      { ...ctx.repo, ref: sha, per_page: 100 }
    )) {
      latest = data.find((item) => item.context === cfg.statusContext);
      if (latest) break;
    }
    const [prevPrefix, prevAttempt] = (latest?.target_url || '').split('/attempts/');
    if (prevPrefix !== prefix || !/^\d+$/.test(prevAttempt || '') || Number(prevAttempt) > attempt) {
      return;
    }
  }

  let details = '';
  try {
    const allJobs = await github.paginate(github.rest.actions.listJobsForWorkflowRun, {
      ...ctx.repo,
      run_id: ctx.runId,
      filter: 'all',
      per_page: 100,
    });
    details = formatJobReport(mergeJobsUpToAttempt(allJobs, attempt), {
      link,
      excludeJobs: cfg.excludeJobs,
      gateJobs: cfg.gateJobs,
    });
  } catch {
    // Never block status/comment reporting if the job-list lookup fails.
  }

  if (result === 'success') {
    if (cfg.statusContext) await setStatus('success', `${cfg.label}: success`);
    return reply(`${title} for \`${sha}\`: **success**. ${link}.${details}`);
  }
  if (result === 'cancelled') {
    const { data: pr } = await github.rest.pulls.get({ ...ctx.repo, pull_number: issue_number });
    const superseded = pr.head.sha !== sha;
    if (cfg.statusContext) {
      await setStatus('failure', `${cfg.label}: ${superseded ? 'superseded' : 'cancelled'}`);
    }
    if (!superseded && pr.state === 'open') {
      await reply(`${title} for \`${sha}\`: **cancelled**. ${link}.${details}`);
    }
    return;
  }
  if (cfg.statusContext) await setStatus('failure', `${cfg.label}: ${result || 'incomplete'}`);
  await reply(`${title} for \`${sha}\`: **failure**. ${link}.${details}`);
}

async function hasPassingCheckRun(github, ctx, sha, checkName) {
  try {
    const runs = await github.paginate(github.rest.checks.listForRef, {
      ...ctx.repo,
      ref: sha,
      check_name: checkName,
      filter: 'all',
      per_page: 100,
    });
    const completed = runs
      .filter(
        (r) =>
          r.app?.slug === 'github-actions' &&
          r.status === 'completed' &&
          r.conclusion !== 'cancelled' &&
          r.conclusion !== 'skipped'
      )
      .sort((a, b) => a.id - b.id);
    const latest = completed[completed.length - 1] || null;
    return { passed: latest?.conclusion === 'success', latest };
  } catch (err) {
    return { passed: false, latest: null, error: err };
  }
}

async function planDispatch({ github, context: ctx, core }, cfg) {
  if (ctx.eventName === 'schedule') {
    if (cfg.scheduleCheckName) {
      const check = await hasPassingCheckRun(github, ctx, ctx.sha, cfg.scheduleCheckName);
      if (check.error) {
        core.warning(
          `Failed to query prior ${cfg.scheduleCheckName} check runs (${check.error.message}); running scheduled job.`
        );
      } else if (check.passed) {
        const msg = `Skipping scheduled run: commit \`${ctx.sha.slice(0, 7)}\` already passed [${cfg.scheduleCheckName}](${check.latest.html_url}).`;
        core.info(msg);
        await core.summary.addRaw(`${msg}\n`).write();
        return emit(core, {
          run: false,
          is_full_main: false,
          checkout_sha: '',
          pr_number: '',
          targets: '',
          concurrency_group: '',
        });
      } else if (check.latest) {
        core.info(
          `Re-running scheduled job: latest ${cfg.scheduleCheckName} for ${ctx.sha.slice(0, 7)} ended with '${check.latest.conclusion}' (${check.latest.html_url}).`
        );
      } else {
        core.info(
          `No completed ${cfg.scheduleCheckName} check run found for ${ctx.sha.slice(0, 7)}; running scheduled job.`
        );
      }
    }
    const sel = parseTargets('all', cfg.targets, cfg);
    return emit(core, {
      run: true,
      is_full_main: true,
      checkout_sha: ctx.sha,
      pr_number: '',
      targets: sel.label,
      concurrency_group: cfg.scheduleGroup || `${cfg.dispatchPrefix}-schedule`,
      ...sel.flags,
    });
  }

  let parsed;
  try {
    parsed = parseTargets(process.env.INPUT_TARGETS || 'all', cfg.targets, cfg);
  } catch (err) {
    return core.setFailed(err.message);
  }

  const prNumRaw = (process.env.INPUT_PR_NUMBER || '').trim().replace(/^#/, '');
  const prSha = (process.env.INPUT_PR_SHA || '').trim().toLowerCase();
  if (prSha && !SHA_RE.test(prSha)) {
    return core.setFailed('pr_sha must be a full 40-character hexadecimal commit SHA.');
  }

  let checkoutSha = ctx.sha;
  let prNumber = '';
  let concurrencyGroup = `${cfg.dispatchPrefix}-dispatch-${ctx.sha}-${parsed.label}`;

  if (prNumRaw) {
    if (!/^[1-9]\d*$/.test(prNumRaw)) return core.setFailed(`Invalid pr_number: ${prNumRaw}`);
    const pull_number = Number(prNumRaw);
    const pinned = await pinOpenPr(github, ctx, pull_number);
    if (pinned.error === 'unsupported_pr') return core.setFailed(`PR #${pull_number} is ${pinned.pr.state}.`);
    if (pinned.error === 'changed') return core.setFailed(`PR #${pull_number} changed while resolving head; retry.`);
    if (prSha && prSha !== pinned.sha) {
      return core.setFailed(`PR #${pull_number} head (${pinned.sha}) does not match pr_sha (${prSha}).`);
    }
    checkoutSha = pinned.sha;
    prNumber = String(pull_number);
    concurrencyGroup = `${cfg.dispatchPrefix}-pr-${pull_number}-${parsed.label}`;
  } else if (prSha) {
    await github.rest.repos.getCommit({ ...ctx.repo, ref: prSha });
    checkoutSha = prSha;
    concurrencyGroup = `${cfg.dispatchPrefix}-dispatch-${prSha}-${parsed.label}`;
  }

  const defaultSet = cfg.defaultTargets || cfg.targets;
  const isFullMain = !prNumber && checkoutSha === ctx.sha && defaultSet.every((t) => parsed.flags[t]);

  if (cfg.summaryHeading) {
    await core.summary
      .addHeading(cfg.summaryHeading, 3)
      .addList([
        `Commit SHA: \`${checkoutSha}\``,
        `Targets: \`${parsed.label}\``,
        ...(prNumber ? [`PR: \`#${prNumber}\``] : []),
      ])
      .write();
  }

  emit(core, {
    run: true,
    is_full_main: isFullMain,
    checkout_sha: checkoutSha,
    pr_number: prNumber,
    targets: parsed.label,
    concurrency_group: concurrencyGroup,
    ...parsed.flags,
  });
}

module.exports = {
  handleCommentRequest,
  handleCommentReport,
  planDispatch,
  hasPassingCheckRun,
  hasWriteAccess,
  pinOpenPr,
  parseTargets,
  formatTargetLabel,
  classifyPrFiles,
  mergeJobsUpToAttempt,
  formatJobReport,
};
