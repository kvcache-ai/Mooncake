# Contributing to Mooncake


Thank you for your interest in contributing to Mooncake! Our community warmly welcomes everyone and values all contributions, whether big or small. Motivated by the [contribution guidelines](https://docs.vllm.ai/en/latest/contributing/overview.html) in the vLLM community, here are several ways you can get involved in the project:

- Identify and report any issues or bugs.
- Request or add support for a new component of Mooncake (such as a new transport class).
- Suggest or implement new features.
- Improve documentation or contribute a how-to guide.
- More unit tests and evaluation scripts.


# Contribution Guidelines

## Developer Certificate of Origin (DCO)

Contributions must comply with the [Developer Certificate of Origin 1.1](DCO).
By adding a `Signed-off-by` trailer to a commit, you certify that you have the
right to submit the contribution under the project's open source license.
Read the DCO before signing off, and sign off every commit you contribute,
including documentation-only changes.

Use your name and email address matching the commit author. Configure your Git
identity before committing:

```bash
git config user.name "Your Name"
git config user.email "you@example.com"
git commit -s -m "[Doc] Describe the change"
```

The `-s` option appends this trailer to the commit message:

```text
Signed-off-by: Your Name <you@example.com>
```

A DCO sign-off is separate from cryptographic commit signing (`git commit -S`);
a cryptographic signature does not replace the trailer. Only sign off work you
can certify under the DCO; do not add another person's sign-off for them.

If your most recent, unpushed commit is missing your sign-off, add it with:

```bash
git commit --amend --no-edit -s
```

Check the commits in your pull request with `git log origin/main..HEAD`.
For already-pushed commits, coordinate with collaborators before rewriting
history to repair missing sign-offs. When squashing or rebasing, preserve the
applicable sign-off trailers in the resulting commits.

### Maintainer setup

The [DCO Check workflow](.github/workflows/dco-check.yml) checks every non-merge
commit in a pull request for a `Signed-off-by` trailer matching the commit
author's name and email. It runs when a PR is opened, updated, reopened, or
edited (including a base-branch change). Organization members and bot-authored
commits are checked as well; merge commits are skipped.

A repository administrator must make the `Developer Certificate of Origin`
check required in the branch protection rule or ruleset for the target branch.
Adding the workflow alone does not enable a required check.

The workflow does not require the [DCO GitHub App](https://github.com/apps/dco).
If the App is also enabled, [`.github/dco.yml`](.github/dco.yml) requires
sign-offs from organization members for that separate check.

## Pull Requests & Code Reviews

### PR Title and Classification

Use a prefixed PR title to indicate the type or module affected by the changes.
Prefer one of the following documented prefixes:

- ``[Bugfix]`` for bug fixes.
- ``[CI/Build]`` for build or continuous integration improvements.
- ``[Doc]`` for documentation fixes and improvements.
- ``[Conductor]`` for changes in the ``mooncake-conductor``.
- ``[Integration]`` for changes in the ``mooncake-integration``.
- ``[P2PStore]`` for changes in the ``mooncake-p2p-store``.
- ``[Store]`` for changes in the ``mooncake-store``.
- ``[TransferEngine]`` for changes in the ``mooncake-transfer-engine``.
- ``[Misc]`` for PRs that do not fit the above categories. Please use this
  sparingly.

The project history also contains common aliases and module prefixes. Use these
when they better match the change scope: ``[Bug fix]``, ``[Build]``, ``[CI]``,
``[Docs]``, ``[EP]``, ``[Feature]``, ``[MUSA]``, ``[PG]``, ``[TE]``,
``[TENT]``, and ``[Wheel]``.

### Automatic PR Size Labels

PRs receive one size label based on GitHub's total added and deleted lines:

| Label | Changed lines (additions + deletions) |
|-------|-------------------------------------|
| `size/S` | 0–99 |
| `size/M` | 100–1,000 |
| `size/L` | More than 1,000 |

The label is recalculated when a PR is opened, updated with new commits,
reopened, or edited (including a base-branch change). The workflow creates
missing size labels and replaces outdated size labels while preserving other
labels. All files count toward this size, including tests, documentation, and
generated files; the label is a review aid, not an RFC requirement.

### Notes for Large Changes

Please keep changes as concise as possible. For major architectural changes
(>500 LOC excluding kernel/data/config/test), we expect a GitHub issue (RFC)
that discusses the technical design and justification. Otherwise, the PR may be
tagged with `rfc-required` and might not be reviewed until an RFC is provided.


### Development Workflow & Pre-commit Hooks

Mooncake uses [pre-commit](https://pre-commit.com/) to enforce consistent formatting and lightweight static checks across Python, C++, CMake, and Store-RS Rust sources.

#### Included Hooks
| Type | Tool | Purpose |
|------|------|---------|
| Generic | trailing-whitespace / end-of-file-fixer | Basic hygiene |
| Project | `./scripts/code_format.sh --staged` | Format staged C/C++ changes before commit |
| Python | ruff / ruff-format | Lint + format (includes import sorting) |
| Store-RS Rust | `cargo fmt` / `cargo clippy` | Check Store-RS formatting and lint its Rust crates |
| Spelling | codespell | Catch common typos (ignores domain-specific words) |
| CMake | cmake-format | Keep build scripts readable |
| Meta | check-yaml / check-merge-conflict / check-added-large-files | Prevent bad commits |

#### Setup
```bash
pip install -r requirements.txt
pre-commit install
```

After installation, every commit formats only the added or modified lines in
staged C/C++ files. If the hook rewrites a file, review and re-stage it before
committing again. Use `./scripts/code_format.sh --all` only when intentionally
formatting the whole project.

#### Usage
After `pre-commit install`, hooks run on each commit. To run them manually on
staged files (the first run may install hook environments):
```bash
pre-commit run
```

The Store-RS Rust hooks run only when files under `mooncake-store-rs/` change.
Clippy uses the configured CMake build and its native shim libraries. Set
`MOONCAKE_ROOT_DIR`, `MOONCAKE_BUILD_DIR`,
`MOONCAKE_CLASSIC_SHIM_LIB_PATH`, and `MOONCAKE_TENT_SHIM_LIB_PATH` to the
absolute paths from that build before running the hook.
Before opening a PR, run hooks only on files changed against the PR base
(default `origin/main`). The C/C++ hook remains limited to staged or changed
line ranges:
```bash
git fetch origin main
pre-commit run --files $(git diff --name-only --diff-filter=ACMR origin/main...HEAD)
```
Use full-repo checks only for intentional whole-project cleanup; do not fold
unrelated rewrites into a feature PR. Prefer `./scripts/code_format.sh --all`
for a deliberate whole-project C/C++ format:
```bash
pre-commit run --all-files
```
Update hook versions occasionally:
```bash
pre-commit autoupdate
git add .pre-commit-config.yaml
git commit -s -m "chore: pre-commit autoupdate"
```

If clang-format or its `git-clang-format` helper is missing, install the LLVM
20 package (Ubuntu example):
```bash
sudo apt-get update && sudo apt-get install -y clang-format-20
```

You can temporarily skip hooks:
```bash
git commit -s -m "wip: skipping hooks" --no-verify
```
But please avoid using `--no-verify` for routine commits to keep code quality high.

#### CI Integration
GitHub pull-request and push checks validate only added or modified C/C++ line
ranges relative to the selected base revision. This avoids failing a focused
change solely because an otherwise untouched part of the same file has older
formatting. Changed-line selection is delegated to LLVM's `git-clang-format`
helper so the local hook and CI use the same Git-aware behavior.

The configuration also supports automatic fixing PRs via `pre-commit.ci` if
enabled. To activate, add the repository in the pre-commit.ci dashboard; no
further changes are needed.


## Store-RS Test Entry Point

Run the root Store-RS smoke entry point from the repository root after building
the Rust workspace and installing the `python` CMake component to a prefix:

```bash
scripts/ci/run_store_rs_smoke.sh
```

It runs Store-RS library and binary unit tests, checks the installed Store-RS
Python facade and all three Store-RS commands, then validates dummy and routed
TCP/classic-TE read/write paths against the installed package. See the
[Store-RS validation guide](docs/source/deployment/store-rs/testing.md) for its
required paths and the scenario-specific commands for heavier coverage.

## Code Quality

The PR needs to meet the following code quality standards:

- We adhere to [Google Python style guide](https://google.github.io/styleguide/pyguide.html) and [Google C++ style guide](https://google.github.io/styleguide/cppguide.html).
- The code needs to be well-documented to ensure future contributors can easily understand the code.
- Include sufficient tests to ensure the project stays correct and robust. This includes both unit tests and integration tests.
- Please add documentation to ``doc/`` if the PR modifies the user-facing behaviors of Mooncake. It helps Mooncake users understand and utilize the new features or changes.


**Finally, thank you for taking the time to read these guidelines and for your interest in contributing to Mooncake.
All of your contributions help make Mooncake a great tool and community for everyone!**
