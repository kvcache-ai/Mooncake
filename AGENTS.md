# AGENTS.md

## `docs/` Directory Changes

- Before modifying files under `docs/`, read `docs/AGENTS.md`.

## Project Skills

- For guided source-code deep dives or code-reading reports, use
  [source-code-deep-dive](.claude/skills/source-code-deep-dive/SKILL.md): start
  with the module skeleton, then trace real flows and explain core methods
  with source evidence. Scale the workflow to the requested depth.

## Pull Request Guidelines

- Follow `CONTRIBUTING.md` for PR title prefixes, RFC expectations, and
  contribution workflow.
- Before opening a PR for nontrivial work, check whether an existing issue or
  open PR already covers the same change. If the work overlaps, explain the
  difference instead of duplicating it.
- Do not open low-value busywork PRs for isolated typo, style, or mechanical
  changes unless they are part of a substantive requested change.
- Use `.github/pull_request_template.md` when preparing a PR, and fill in the
  relevant sections for description, module, type of change, testing,
  checklist, and AI assistance disclosure.
- For AI-assisted changes, make sure the human submitter has reviewed every
  changed line and can defend the change end-to-end.
- Before handoff, run pre-commit on the files touched by the change when the
  toolchain is available (see `CONTRIBUTING.md` for the PR-scoped
  `pre-commit run --files ...` command). Do not use
  `pre-commit run --all-files` for routine PRs; if it rewrites unrelated
  files, leave those edits out of the PR.
- Keep PRs lean: review `git diff` before staging, and include only changes
  required for the requested task.
