# CI after the pull request event policy change

GitHub is [enforcing the default event policy for affected public repositories
on December 2, 2026][policy]. Do not allow `pull_request_target` repository-wide
to preserve hardware CI.

| Old entry point | Replacement |
| --- | --- |
| `run-ci` label or PR review approval | Ordinary CI remains automatic; comment `/ci heavy` or `/ci all` for heavy CI. `/ci` is an optional ordinary-only run. |
| `run-e2e-ci` label | In the upstream repository, open **E2E CI**, select **Run workflow**, and leave the branch set to `main`. |
| `run-hygon-ci` label | In the upstream repository, open **Hygon HCU Build & Test**, select **Run workflow**, and leave the branch set to `main`. |

## PR comment CI

Ordinary CI still runs automatically when a PR targeting `main` or `release/**`
is opened, updated with new commits, or reopened. This includes the fast checks
and, when documentation paths change, Sphinx validation. Consecutive PR updates
cancel older automatic runs. These runs retain GitHub's native fork-approval
policy and test the PR merge revision, as before.

On an open PR targeting `main` or `release/**`, post one of these commands in
the **Conversation** tab (not an inline code-review comment):

| Command | Who may request it | Work performed |
| --- | --- | --- |
| `/ci` | Anyone who can comment on the PR | Optional ordinary-only run, plus the Sphinx build when docs paths changed. |
| `/ci heavy` | A user with effective repository Write, Maintain, or Admin permission | Ordinary checks first, then the heavy groups selected by changed paths. |
| `/ci all` | A user with effective repository Write, Maintain, or Admin permission | Ordinary checks, Sphinx, and every heavy group, regardless of paths. |

Commands must occupy the whole comment. `/ci heavy` and `/ci all` query the
comment author's live repository permissions, including access granted through
teams and custom roles. Organization membership or PR author association alone
does not authorize heavy CI. An unauthorized request receives a comment and
does not start builds or change CI statuses.

Ordinary CI contains formatting, spelling, Python checks, contract checks,
CI-script tests, and tests that need no native project build. Heavy CI contains
wheel builds (CUDA, CUDA 13 x86/ARM, ROCm and XPU), Ubuntu wheel consumer tests,
native CTest/Rust tests, TENT, Store-RS, and the macOS master build.
`.github/ci-paths.json` defines the groups. The trusted handler selects paths,
including the old path of renamed files; incomplete or very large API file
lists conservatively select every group.

These commands replace the review/label approval entry points for heavy CI.
Each new PR commit automatically starts ordinary CI; heavy CI needs a new writer
comment for the new revision. `/ci` remains available for an additional ordinary
run, but is not needed to start the automatic checks. `ci-main.yml` handles both
automatic PR checks and `main` / `release/**` push builds, retaining the workflow
name used by E2E to locate wheel artifacts. Both entry points call the same
`ci.yml` execution workflow; test steps are not duplicated.
Nightly, release, DCO, and hardware workflows retain their own triggers.

### Revision and permission boundaries

`ci-comment.yml` loads the handler and path rules from its own default-branch
workflow revision. The request job snapshots the PR head SHA and base SHA, then
passes those immutable revisions to the read-only `ci.yml` execution workflow
and every nested wheel builder. A concurrent PR update while preparing the
request is rejected. Comment runs test the head commit against the snapshotted
base for changed-line checks; automatic PR runs test the synthetic merge commit.

Request and reporting jobs have narrowly scoped write permissions and never
execute PR code or download build artifacts. Build/test jobs have only
`contents: read`, use `persist-credentials: false`, inherit no repository
secrets, and run on disposable GitHub-hosted runners. Do not move these jobs
onto privileged self-hosted runners. Cargo and Homebrew caches are disabled for
comment runs, and compiler cache access is read-only.

Automatic PR runs publish an **Automatic Ordinary CI** check on the PR merge
revision. The comment reporter publishes the **Ordinary CI** and **Heavy CI**
commit statuses on the tested head SHA, with a link to the workflow attempt.
The comment-only Ordinary CI status is supplemental: it cannot replace the
automatic merge-revision check. An ordinary request
cannot mark heavy CI successful for source changes. If no heavy paths changed,
the trusted handler marks Heavy CI successful without allocating heavy jobs.
Runs finishing out of order cannot overwrite status contexts claimed by newer
requests. Results for an old SHA never satisfy checks for a new head SHA.

### One-time repository setup

1. Merge the handler, workflow, and path rules into the default branch. The
   `issue_comment` trigger is not active while these files exist only in a PR.
2. Allow the workflow and the actions it uses in the repository/organization
   Actions policy. The workflow declares permissions per job; no PAT, GitHub
   App, global write-token default, or `ci-heavy` environment is needed.
3. To enforce CI before merging, require the **Automatic Ordinary CI** check and
   the **Heavy CI** commit status in the target branch's protection/ruleset.
   Replace any old **CI Gate** or standalone macOS required check. Do not require
   the comment-only **Ordinary CI** status: automatic PR checks do not write it.
   Comment-triggered job checks are attached to the default branch, so use the
   explicit Heavy CI status for the PR head. Ensure its expected source matches
   the GitHub Actions token that posts it. When no heavy paths changed, `/ci`
   records a no-heavy-work success without allocating heavy jobs.
4. Verify on a test PR: automatic ordinary checks on opening and pushing, an
   external `/ci`, a rejected external `/ci heavy`, an accepted writer
   `/ci heavy`, `/ci all`, and a new commit after a passed run. Confirm that
   the new commit starts ordinary checks but requires a fresh heavy request.

The native fork approval policy still applies to workflows triggered by PR
events. This comment entry point intentionally allows anyone who can comment
to request ordinary checks, so it must enforce its own execution isolation and
resource limits. A command must never accept arbitrary shell commands, runner
labels, workflow paths, or credentials from the comment.

## Hardware and metadata workflows

A hardware run tests the exact upstream `main` commit selected at dispatch.
It is **not** a pre-merge check of a PR head. A workflow run on a different ref
or a fork is not a valid substitute. Confirm the tested SHA on the Actions run
before using the result. If a merge ruleset currently requires pre-merge hardware
checks, agree on a safe migration with the runner owners before merging this
change; do not treat a skipped or post-merge run as equivalent. Restoring
pre-merge hardware coverage requires a separate isolated runner design.

**Auto Label PRs**, **PR Size**, and **PR Tidy** still use
`pull_request_target` for metadata writes. Their automatic behavior is not
restored by this change. Keep the default block unless the maintainers separately
approve a policy limited to reviewed metadata-only workflows.

[policy]: https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target#default-policy-for-pull_request_target
