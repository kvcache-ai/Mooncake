# CI after the pull request event policy change

GitHub is [enforcing the default event policy for affected public repositories
on December 2, 2026][policy]. Do not allow `pull_request_target` repository-wide
to preserve hardware CI.

| Old entry point | Replacement |
| --- | --- |
| `run-ci` label or PR review approval | Ordinary CI remains automatic in `ci.yml`; a repository writer comments `/ci` for path-selected heavy jobs or `/ci all` for every heavy group. |
| `run-e2e-ci` label | **E2E CI** runs automatically on `main` at 10:00, 14:00, and 19:00 UTC+8 when `main`'s current commit has no passing **E2E Gate** check run (00:00 UTC+8 is covered by **Nightly Build & Test**, evaluated separately), uses `cancel-in-progress: false` so overlapping ticks do not abort active hardware runs, updates the `e2e-status` tracking issue with a per-run comment, and remains manually runnable via **Run workflow** on `main`. |
| `run-hygon-ci` label | In the upstream repository, open **Hygon HCU Build & Test**, select **Run workflow**, and leave the branch set to `main`. |

## PR comment CI

Ordinary CI runs automatically in `.github/workflows/ci.yml` when a PR targeting
`main` or `release/**` is opened, updated with new commits, or reopened. This
includes `fast-checks` and, when documentation paths change, Sphinx validation.
Consecutive PR updates cancel older runs. These runs retain GitHub's native
fork-approval policy, test the PR merge revision, and publish the
**Automatic Ordinary CI** check.

Heavy Linux jobs live in the shared reusable workflow
`.github/workflows/_ci-heavy.yml`. On an open PR targeting `main` or
`release/**`, post one of these commands in the **Conversation** tab (not an
inline code-review comment):

| Command | Who may request it | Work performed |
| --- | --- | --- |
| `/ci` | Effective repository Write, Maintain, or Admin permission | Heavy groups selected by changed paths (`src`, `tent`, `store_rs`); skips ordinary checks and marks **Heavy CI** green immediately when no heavy paths changed. |
| `/ci all` | Effective repository Write, Maintain, or Admin permission | All heavy groups (`src`, `tent`, `store_rs`), regardless of changed paths. |

Commands must occupy the whole comment (trailing whitespace is ignored; the
comment must start with `/ci`) and be posted by a human GitHub user account.
Both commands query the commenter's live repository permissions, including team
grants and custom roles. Unauthorized requests receive a comment and do not
start builds, cancel running jobs, or change commit statuses.

Ordinary CI and comment-triggered heavy CI do not overlap: `/ci` does not rerun
`fast-checks` or Sphinx, and a new authorized `/ci` or `/ci all` for the same
PR cancels any older in-progress heavy run. Each new PR commit automatically
reruns ordinary CI and requires a new writer command for **Heavy CI**.

Post-merge pushes to `main` and `release/**` run directly in `ci.yml` (without
a merge queue), executing `fast-checks` followed by path-selected documentation
and heavy groups while refreshing shared `sccache` and Cargo caches. Branch
pushes use `cancel-in-progress: false` so an in-flight post-merge run finishes
while rapid merges coalesce into a single pending run, and
`scripts/ci/resolve_push_base.py` widens the diff base across superseded
`cancelled` push runs so skipped intermediate merges are still covered.
`e2e-ci.yml` builds its own CUDA 13 wheel, and macOS builds remain on
`main`/`release/**` pushes in `ci-macos.yml` per #6118 using the same
concurrency and base-resolution behavior.

### Revision and permission boundaries

`ci-comment.yml` loads `scripts/ci/comment_ci.py` and `.github/ci-paths.json`
from its own default-branch `github.workflow_sha`. The `request` job snapshots
the PR head SHA, selects heavy groups (including both paths of renames, and
conservatively selecting all groups if the API file list is truncated), and
rejects requests if the PR changes during preparation.

`request` and `report` jobs hold narrowly scoped write permissions and never
check out PR code or download artifacts. Heavy build jobs in `_ci-heavy.yml`
run on disposable GitHub-hosted runners with `contents: read`,
`persist-credentials: false`, no secrets, and read-only `sccache` / Cargo
caches (`save-if` disabled outside `push` and `schedule`). Out-of-order
completions cannot overwrite a **Heavy CI** status claimed by a newer run or
attempt, and old SHA results never satisfy checks on a newer head SHA.

### One-time repository setup

1. Merge the handler, workflows, and path rules into the default branch. The
   `issue_comment` trigger becomes active only after landing on `main`.
2. In the target branch's ruleset, require **Automatic Ordinary CI** and the
   **Heavy CI** commit status, replacing the old **CI Gate** requirement. No
   PAT, GitHub App, global write-token default, or `ci-heavy` environment is
   needed.
3. Verify on a test PR: automatic ordinary checks on push, rejected external
   `/ci` comments, accepted writer `/ci` on both code and docs-only PRs,
   cancellation when sending a second `/ci`, and fresh heavy authorization on
   a new commit.

## Hardware and metadata workflows

A hardware run tests the exact upstream `main` commit at the scheduled or
dispatched time. It is **not** a pre-merge check of a PR head. Confirm the
tested SHA on the Actions run or the `e2e-status` tracking issue before using
the result.

**Auto Label PRs**, **PR Size**, and **PR Tidy** still use
`pull_request_target` for metadata writes. Their automatic behavior is not
restored by this change.

[policy]: https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target#default-policy-for-pull_request_target
