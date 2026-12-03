# Main branch merge queue

`Build & Test (Linux)` and `Build (macOS)` validate the merge group's commit
before it reaches `main`. They no longer run on pushes to `main`. PR checks,
manual runs, and push checks on `release/**` remain available.

Queue runs reuse the existing build and test jobs. Path selection compares
`merge_group.base_sha` with the checked-out group commit, including changes
from every PR in that group. Formatting and changed-Python checks use the same
base. The existing non-PR approval policy enables queue builds automatically.

The macOS path list is unchanged, but selection now runs inside the workflow
so every PR and queue run can report `macOS Gate`. That gate requires the build
and smoke test to succeed when selected, permits a skipped build for unrelated
changes, and rejects failed or cancelled selection/build jobs.

## Repository settings and rollout

Workflow changes do not enable GitHub's repository settings. After these
workflows have landed on `main`, a repository administrator must:

1. Enable **Require status checks to pass** for `main` and select **CI Gate**
   and **macOS Gate**, with GitHub Actions as their expected source. These
   checks are required for both PRs and merge groups.
2. Enable **Require merge queue** for `main`, using the existing squash merge
   policy. Set the check timeout long enough for the existing CI jobs; the
   longest individual job timeout is 120 minutes and dependent jobs add time.
3. Put a PR into the queue and confirm both gates report on the queue commit
   before GitHub merges it. Exercise source, macOS-related, and documentation
   changes to verify path selection.

Configure the workflow support and required checks together: a queue without
required checks does not enforce CI, while required checks without
`merge_group` support cannot complete. Do not enable the queue before the
workflow changes are available on `main`.

The `Deploy documentation to GitHub Pages` workflow still publishes after a
matching push to `main`; publishing a queue candidate would deploy unmerged
documentation. Documentation validation continues through the existing
`docs-check` job in `CI Gate`. Scheduled nightly tests, manually dispatched
hardware E2E tests, and tag-based releases retain their existing triggers.

See [GitHub's merge queue documentation][merge-queue] for the repository
settings and event lifecycle.

[merge-queue]: https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue
