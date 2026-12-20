## Description

<!-- A clear and concise description of the changes. Link to any relevant issues. -->

## Suggested Merge Priority

<!-- Select one. Maintainers assign the final priority label (priority:P0–priority:P3). -->
<!-- Default to P2 unless there is a clear reason for higher priority.
     For P0/P1, explain the impact, affected users, and urgency in the Description.
     Priority reflects user impact and urgency, not the author's preferred timeline. -->

- [ ] P0 — Urgent: Critical security vulnerability, data loss/corruption, or widespread production outage requiring immediate action
- [ ] P1 — High: Significant correctness or stability issue in existing functionality, or a regression blocking users without a practical workaround
- [x] P2 — Normal: Routine bug fix, validated performance/compatibility improvement, or new feature for a confirmed use case
- [ ] P3 — Low: Experimental feature, optional enhancement, refactoring, or cleanup with no urgent user impact

## Module

- [ ] Transfer Engine (`mooncake-transfer-engine`)
- [ ] Mooncake Store (`mooncake-store`)
- [ ] Mooncake Store Rust (`mooncake-store-rs`)
- [ ] Mooncake Conductor (`mooncake-conductor`)
- [ ] Reshard (`mooncake-reshard`)
- [ ] Mooncake EP (`mooncake-ep`)
- [ ] Mooncake PG (`mooncake-pg`)
- [ ] Integration (`mooncake-integration`)
- [ ] P2P Store (`mooncake-p2p-store`)
- [ ] Python Wheel (`mooncake-wheel`)
- [ ] Common (`mooncake-common`)
- [ ] Mooncake RL (`mooncake-rl`)
- [ ] CI/CD
- [ ] Docs
- [ ] Other

## Type of Change

- [ ] Bug fix
- [ ] New feature
- [ ] Refactor
- [ ] Breaking change
- [ ] Documentation update
- [ ] Performance improvement
- [ ] Other

## How Has This Been Tested?

<!-- Describe the tests you've run. Include commands and output if applicable. -->

**Test commands:**
```bash
git fetch origin main
pre-commit run --files $(git diff --name-only --diff-filter=ACMR origin/main...HEAD)
./scripts/code_format.sh --check --changed-lines --base origin/main
```

**Test results:**
- [ ] Unit tests pass
- [ ] Integration tests pass (if applicable)
- [ ] Manual testing done (describe below)

## Checklist

- [ ] Every commit I contribute includes my `Signed-off-by` trailer certifying the [DCO](https://github.com/kvcache-ai/Mooncake/blob/main/DCO)
- [ ] I have performed a self-review of my own code
- [ ] I have formatted my code using `./scripts/code_format.sh`
- [ ] I have run pre-commit on the files changed in this PR and all hooks pass
- [ ] I have updated the documentation (if applicable)
- [ ] I have added tests to prove my changes are effective
- [ ] For changes >500 LOC: I have filed an RFC issue

## AI Assistance Disclosure

<!-- If AI tools were used, please disclose. This helps reviewers focus attention. -->

- [ ] No AI tools were used
- [ ] AI tools were used (specify below)

<!-- If AI tools were used, briefly describe which tool and what it helped with.
     The human submitter is responsible for understanding and defending all changes. -->
