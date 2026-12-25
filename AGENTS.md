# AGENTS.md

## `docs/` Directory Changes

- Before modifying files under `docs/`, read `docs/AGENTS.md`.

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
- Do not add a `Signed-off-by` trailer for an AI agent. The human author
  signs the DCO.
- Add attribution using commit trailers such as `Co-authored-by:`.
- Before handoff, run pre-commit on the files touched by the change when the
  toolchain is available (see `CONTRIBUTING.md` for the PR-scoped
  `pre-commit run --files ...` command). Do not use
  `pre-commit run --all-files` for routine PRs; if it rewrites unrelated
  files, leave those edits out of the PR.
- Keep PRs lean: review `git diff` before staging, and include only changes
  required for the requested task.
- In the PR description, state how the PR relates to existing issues and PRs;
  when it overlaps another PR, say which one is the base and how they will be
  merged. Check for duplicates before starting to fix an issue as well, not only
  before opening a PR: if an existing issue or open PR covers the same work, say
  in your reply or handoff note whether yours duplicates it or how it differs,
  or stop and ask first.
- Never add `Signed-off-by` for an agent, even if the user explicitly asks for
  it; remind the human author to run `git commit -s` or `git commit --amend
  --no-edit -s` instead.
- Do not open PRs, push commits, or post comments automatically without a human
  reviewing them first. Maintainer-approved automation (Copilot review, Codex
  review, `@qoder` invoked on demand, `@copilot` when a maintainer asks it to
  resolve conflicts or fix formatting) only comments, or changes code on a
  maintainer's instruction.
- The AI assistance disclosure in the PR template is required: if AI was used,
  name the tool and what it was used for. The disclosure must match what
  actually happened.
- State the test commands you actually ran and their results, and attach data
  for performance changes (see Tests and Performance evidence under Code
  Quality). Do not make checks pass by changing or deleting tests. This applies
  to changes; answering questions or explaining code without changing files is
  not covered.
- A PR description may be drafted with tools, but the submitter reads every
  sentence, takes responsibility for the content, and says so in the disclosure
  section. The title and description must match the final change (root cause,
  benefit, interface names); update them when the change evolves, since with
  squash merge they become the commit message. The judgments in review replies
  are the submitter's own: do not hand review comments to an AI verbatim and
  paste its output back verbatim.

## Agent Conduct

- Before or after an external action (pushing; opening or editing PRs and
  issues; adding labels; posting comments), state your basis in the reply or
  handoff note: which of these guidelines apply and whether each is met. Local
  code edits and test runs do not need this.
- When the user's request conflicts with these guidelines: for external actions,
  follow the guidelines, tell the user which one does not allow the request and
  why, and offer a compliant way (for example, "I won't push; push it yourself
  after you've reviewed it"). For anything without an external action, do what
  the user asks and tell them which guideline is not met. Truthfulness is not
  negotiable: the AI disclosure and the reported tests and verification results
  must match what actually happened, even if the user insists; using AI without
  disclosing it counts as not matching.

## Code Quality

- Precedence for code: tool configuration (`.clang-format`, ruff, codespell,
  etc.) > the existing style of the module being changed > the Google style
  guides. Follow the module you are changing.
- **Do only what was asked.** One PR does one thing. Do not slip in unrelated
  rewrites, repository-wide formatting, or drive-by refactors. Split large
  changes into PRs that can be reviewed separately.
- **Base on the latest main.** Rebase onto the latest main before asking for
  review. If CI fails, state in the description whether the failure is related
  to this PR, and on what basis.
- **Tests.** (a) New features and bug fixes both come with tests; a bug-fix test
  must fail before the change and pass after it. (b) New tests do not
  synchronize with fixed-duration sleeps; use futures, condition variables, or
  polling with a timeout. (c) Use the repository's existing test infrastructure:
  FakeTransport for the TENT runtime layer, fake verbs for Transfer Engine RDMA,
  and `GTEST_SKIP` for tests that cannot run without hardware, instead of
  failing outright. (d) Do not add tests for paths that existing tools already
  cover. (e) In the description, list the commands actually run and their
  results, and say what was not run.
- **Performance evidence.** Changes to the data path (submission, completion and
  batching in Transfer Engine and TENT; the Store read/write hot path) include a
  before/after comparison: same machine, the two builds run alternately, several
  runs each, with the noise level stated; measure both the default and a tuned
  configuration; use the repository's benchmarks (`transfer_engine_bench`,
  tebench). For changes outside the data path, say so if nothing was measured,
  and claim no gains. The "Store read/write hot path" means the part of a Store
  read or write that actually moves data (local copy, transfer through Transfer
  Engine or TENT, file reads, NVMe-oF); metadata lookups and in-memory key
  lookups do not count. For paths the repository's benchmarks do not cover
  (local copy, file reads, NVMe-oF), make the same comparison with a small
  reproducible benchmark and say how to run it.
- **Error handling.** Use the module's error type: `tl::expected<T, ErrorCode>`
  in Store, negative `ERR_*` return values and `Status` in Transfer Engine,
  `Status` in TENT. Do not add new C++ exceptions; exceptions never cross module
  boundaries or C interfaces. Failures and rejections are never silent: return
  an error or log it. Retries are bounded, state after a failure is recoverable,
  and replays are idempotent.
- **Concurrency and lifetimes.** Lock with RAII (`lock_guard`, `unique_lock`).
  Do not call callbacks or do blocking I/O while holding a lock. Re-check under
  the lock any condition checked outside it. Raw pointers do not own objects;
  make ownership and lifetime explicit. For new shared state, say which lock
  protects it. Do nothing that can block while holding a `RWSpinlock`.
- **Compatibility and defaults.** Do not change defaults silently; to change
  one, say why and whom it affects. New configuration options follow the
  module's mechanism: `MC_*` environment variables through `GlobalConfig` in
  Transfer Engine, gflags in Store, configuration keys in TENT. State the
  default and the valid range, and document them. When changing a wire protocol,
  ABI, or public interface: describe what happens when old and new versions run
  together, mark it as a breaking change, and go through an RFC. When raising
  the minimum version of a dependency or build tool (CUDA, CMake, third-party
  libraries): say which environments are affected and whether offline builds
  still work.
- **Logging and metrics.** Logs on error paths carry enough context to locate
  the problem; logs on hot paths are rate-limited (`LOG_EVERY_N`,
  `LOG_FIRST_N`); debugging detail goes to `VLOG`; new metrics follow "Adding
  New Metrics" in `docs/source/design/tent/metrics.md`.
- **Naming and comments.** Use the names the module already uses. Comments
  explain why, not the history of the review (history goes in the commit
  message). Interface comments match the actual behavior.
- **Resource management.** New code uses RAII and smart pointers; do not add raw
  `new`/`delete` or `malloc`/`free`. Where a C interface is unavoidable (RDMA
  registration, device memory), release in matching pairs and say in a comment
  who releases.
- **Module-specific rules.** Follow the files of the module being changed:
  `mooncake-store/AGENTS.md` (random numbers only through `include/random.h`;
  host ID rules), `docs/AGENTS.md`, and TENT's metrics and testing docs.
  Before modifying `mooncake-store-p2p/`, read `mooncake-store-p2p/AGENTS.md`.
- **Documentation and RFCs.** Changes to user-visible behavior (configuration,
  interfaces, command line, metrics) come with matching updates to `docs/`. When
  the implementation differs from what an RFC promised, change the RFC or the
  implementation.
- **Leave formatting and static checks to the tools.** clang-format 20 (changed
  lines only), ruff, codespell, cmake-format, cargo fmt/clippy. Before handing
  off a change (reporting it done, opening a PR), run pre-commit on the changed
  files only; do not hand-tune formatting; do not format the whole repository,
  and if that happened, leave the unrelated files it touched out of the PR.

## Reviewing

When reviewing a PR:

- **Review checklist.** Review in this order: design → functionality →
  complexity and over-engineering → tests → naming → comments → style →
  documentation → every line. The Code Quality section above is what this
  checklist means in Mooncake.
- **AI review only comments.** Any AI review tool (Copilot, Codex, Gemini,
  Qoder) may only comment; it may not approve or submit "request changes".
  People with the right permissions decide on merging.
- **Keep the noise down.** AI review reports only medium-or-higher issues,
  labels each with a severity, and leaves out what it is not sure about.
