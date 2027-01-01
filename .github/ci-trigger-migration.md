# CI after the pull request event policy change

GitHub is [enforcing the default event policy for affected public repositories
on December 2, 2026][policy]. Do not allow `pull_request_target` repository-wide
to preserve hardware CI.

| Old entry point | Replacement |
| --- | --- |
| `run-ci` label or PR review approval | Ordinary CI remains automatic in `ci.yml`; a repository writer comments `/ci` for path-selected heavy jobs or `/ci all` for every heavy group. |
| `run-e2e-ci` label | **E2E CI** runs automatically on `main` at 10:00, 14:00, and 19:00 UTC+8 when `main`'s current commit has no passing **E2E Gate** check run (00:00 UTC+8 is covered by **Nightly Build & Test**, evaluated separately), uses `cancel-in-progress: false` for scheduled ticks, and updates the `e2e-status` tracking issue. For manual or PR runs, repository writers can comment `/e2e [targets\|all\|help]` on an open PR (`e2e-comment.yml`) or manually dispatch **E2E CI** on `main` with `targets` and optional `pr_number` / `pr_sha` (`e2e-ci.yml`). |
| `run-hygon-ci` label | Repository writers can comment `/e2e hygon` (or `/e2e hcu`) on an open PR, dispatch **E2E CI** on `main` with `targets: hygon`, or dispatch **Hygon HCU Build & Test** directly on `main`. |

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
| `/ci` | Effective repository Write, Maintain, or Admin permission | Heavy groups selected by changed paths (`src`, `tent`, `store_rs`, `kvcs`); skips ordinary checks and marks **Heavy CI** green immediately when no heavy paths changed. |
| `/ci all` | Effective repository Write, Maintain, or Admin permission | All heavy groups (`src`, `tent`, `store_rs`, `kvcs`), regardless of changed paths. |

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

### KVCS disk integration

The `kvcs` job builds the checked-out Store and master with libkvcs 0.6.0.
It writes one DFS replica without mounting a memory segment, checks the
bytes directly through EFC, then reads and removes the key from a fresh
Mooncake client. Both Mooncake and EFC must report the key absent.

Run on an x86-64 Linux host with Docker Compose, BuildKit, Python 3 and
`/dev/loop-control`. Only EFC gets `SYS_ADMIN` and loop device access.
Its entrypoint creates two 20 GiB sparse files and detaches the loops on
shutdown. No host data disk is configured.

```bash
git submodule update --init extern/pybind11
cd scripts/ci/kvcs
docker pull ubuntu:24.04
docker tag ubuntu:24.04 local/mooncake-kvcs-ci:base
docker compose build --builder default --build-arg BASE_IMAGE=local/mooncake-kvcs-ci:base master
python3 test.py
```

### Revision and permission boundaries

`ci-comment.yml` and `e2e-comment.yml` share `scripts/ci/workflow_control.js`
(run via `actions/github-script@v8`) checked out from their own default-branch
`github.workflow_sha`, alongside `.github/ci-paths.json`, while keeping
command/target definitions declarative in each workflow YAML. The `request` job
snapshots the PR head SHA, selects heavy groups (including both paths of
renames, and conservatively selecting all groups if the API file list is
truncated), and rejects requests if the PR changes during preparation.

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

Hardware E2E execution lives in the shared reusable workflow
`.github/workflows/_e2e.yml`. It provides default platform targets (`all` /
scheduled `main` runs) and additional fine-grained or opt-in targets:

- **Default targets (`all`)**: `cuda` (CUDA 13 wheel + T-One classic and TENT),
  `store-rs` (appends the Store-RS SGLang case into the CUDA 13 combined wheel
  and T-One jobs), `ascend` (Ascend Hixl), and `xpu` (Intel XPU wheel +
  hardware core), plus `rocm` (ROCm wheel + MI350X external PD) when repository
  variable `NIGHTLY_ROCM_INTEGRATION=true` is enabled (matching `nightly.yml`).
- **Fine-grained & opt-in targets** (explicit selection only; excluded from
  `all` and scheduled runs unless enabled above): `cuda-classic` (`classic`),
  `cuda-tent` (`tent`), `rocm` (when `NIGHTLY_ROCM_INTEGRATION` is unset),
  `xpu-model` (Intel XPU core + vLLM Store/PD model smoke), and `hygon` (`hcu`,
  Hygon HCU wheel + cross-node TE/Store tests).

- **Scheduled `main` E2E (`e2e-ci.yml`)**: Runs automatically at 10:00, 14:00,
  and 19:00 UTC+8 when `main`'s current commit has no passing top-level
  **E2E Gate** check run (00:00 UTC+8 is covered by **Nightly Build & Test**),
  uses `cancel-in-progress: false` so overlapping ticks do not abort active
  hardware runs, and reports full `main` results to the `e2e-status` tracking
  issue via `scripts/ci/e2e_ci.py`.
- **Manual PR comment E2E (`e2e-comment.yml`)**: On an open PR targeting `main`
  or `release/**`, a user with effective Write, Maintain, or Admin permission
  can post a single-line comment: `/e2e`, `/e2e all`, `/e2e help`, or a
  space/comma-separated target list such as `/e2e cuda`, `/e2e cuda-tent rocm`,
  `/e2e store-rs`, `/e2e xpu-model`, or `/e2e hygon`. The trusted `request` job
  checks live permissions, pins the immutable 40-character head SHA, scopes
  concurrency per PR and canonical target set (so orthogonal platform runs on
  the same PR do not cancel each other), and reports per-job status back on the
  PR. Only review-vetted PRs should be triggered on self-hosted hardware.
- **Manual workflow dispatch (`e2e-ci.yml`)**: In the upstream repository, open
  **E2E CI**, leave the branch set to `main`, and optionally set `targets`
  (default `all`), `pr_number`, and/or a 40-character `pr_sha`. Full-`main`
  dispatches (all default targets on `main` without `pr_number`) publish
  **E2E Gate** and report to `e2e-status`; PR and partial-target dispatches
  skip those `main`-only gates so they neither pollute `e2e-status` nor satisfy
  scheduled deduplication.
- **Secret and branch isolation**: All `_e2e.yml` jobs enforce
  `github.repository == 'kvcache-ai/Mooncake'` and
  `github.ref == 'refs/heads/main'`, and only T-One integration jobs receive
  `TONE_USER_NAME` and `TONE_USER_TOKEN`.
- **Hygon HCU (`ci_hygon.yml`)**: Supports both direct upstream `main` dispatch
  and opt-in PR/dispatch invocation via `_e2e.yml` (`hygon` / `hcu`), keeping
  its cross-node host control scripts pinned to `github.workflow_sha` and
  serialized on the shared `hcu-upstream-main` hardware pool.

**Auto Label PRs**, **PR Size**, and **PR Tidy** still use
`pull_request_target` for metadata writes. Their automatic behavior is not
restored by this change.

[policy]: https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target#default-policy-for-pull_request_target
