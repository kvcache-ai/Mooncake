# Release schedule

Mooncake targets **one stable patch release per month**. On the **15th at
02:15 UTC (10:15 Asia/Shanghai)**, GitHub Actions starts a release candidate
(RC). A maintainer approves publication after validation. A failed check can
delay the stable release.

For production, select a stable `vX.Y.Z` from
[GitHub Releases](https://github.com/kvcache-ai/Mooncake/releases)
and pin the corresponding [PyPI version](https://pypi.org/project/mooncake-transfer-engine/).
RC wheels go to TestPyPI. Nightly builds, urgent `.postN` fixes and
hardware-specific releases have separate schedules.

## Monthly cycle

| Stage | What happens |
| --- | --- |
| Select | [Monthly release](https://github.com/kvcache-ai/Mooncake/actions/workflows/monthly-release.yml) selects the latest successful Linux push CI commit on `main` and increments the patch number of the highest stable tag. For example, `v0.3.14.post1` and `npu-v0.3.14.post1` leave the next patch at `v0.3.15`. |
| Freeze | The workflow sets `mooncake-wheel/pyproject.toml` to the stable version on the release branch only. It pushes `release/vX.Y.Z` and `vX.Y.Z-rc1` together. Only release blockers should merge into this branch. |
| Verify | Branch CI runs alongside [Pre-Release](https://github.com/kvcache-ai/Mooncake/actions/workflows/pre-release.yaml). The latter builds the core wheels, validates them on TestPyPI and runs installation and T-One tests. Hardware workflows report separately. |
| Publish | A maintainer selects a passing RC. The workflow tags that exact commit as `vX.Y.Z`. Existing tag workflows rebuild stable wheels for GitHub Releases and PyPI. Check the individual workflows for publication results. |

## Maintainer steps

Open **Actions → Monthly release → Run workflow** on `main`. With **Preview**
checked, inspect the proposed refs and commit in the run summary. A preview
uses read-only permissions and pushes nothing.

- **Start a missed cycle** by leaving `candidate` empty. Clear **Preview**
  to create the branch and RC. The workflow skips a cycle if the next patch
  is in progress, a monthly RC was cut or a stable patch was published this
  UTC month. Start a fresh run to recover a missed schedule in a new month.
- **Approve publication** by entering the full RC tag, for example
  `v0.3.15-rc1`, and clearing **Preview**. The RC must point to the release
  branch tip, carry the expected stable wheel version and have successful
  branch CI and Pre-Release runs at that SHA.
- **Recover from failure** by retrying failed jobs for transient errors.
  For code fixes, merge a reviewed PR into the release branch and push a
  new RC tag such as `v0.3.15-rc2` at the corrected tip. Never move an
  existing tag or replace a published wheel.
- **After publication**, verify the required packages and version on PyPI.
  Run [Publish Master Image](https://github.com/kvcache-ai/Mooncake/actions/workflows/publish-master-image.yaml)
  separately once its wheels are available.

## One-time setup

Install a GitHub App on `kvcache-ai/Mooncake` with repository **Contents**
read and write access. Limit the `monthly-release` environment to `main`.
Set its `MONTHLY_RELEASE_APP_CLIENT_ID` variable and
`MONTHLY_RELEASE_APP_PRIVATE_KEY` secret. Allow the App to create release
branches and tags under the repository's rules.

The workflow requests a short-lived App token only for a push.
[GitHub suppresses push-triggered workflows](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow)
when the push uses the built-in `GITHUB_TOKEN`.
