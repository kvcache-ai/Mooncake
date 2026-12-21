#!/usr/bin/env bash
set -euo pipefail

: "${BASE_REF:?BASE_REF must be set}"
: "${CHECKOUT_REF:?CHECKOUT_REF must be set}"

workspace="${GITHUB_WORKSPACE:-$PWD}"
git config --global --add safe.directory "$workspace" || true

if ! git cat-file -e "${CHECKOUT_REF}^{commit}" 2>/dev/null; then
  if ! git fetch --no-tags origin "$CHECKOUT_REF"; then
    if [ -n "${PR_NUMBER:-}" ]; then
      git fetch --no-tags origin "refs/pull/${PR_NUMBER}/head"
    else
      echo "::error::Failed to fetch PR commit ${CHECKOUT_REF} from origin."
      exit 1
    fi
  fi
fi

git rev-parse --verify "${CHECKOUT_REF}^{commit}" >/dev/null

if ! git -c user.name="Mooncake CI" -c user.email="ci@mooncake.local" \
  merge --no-edit "$CHECKOUT_REF"; then
  echo "::error title=Merge conflict::PR commit ${CHECKOUT_REF} has merge conflicts with base ${BASE_REF}. Please rebase and re-run /ci."
  git merge --abort 2>/dev/null || true
  exit 1
fi
