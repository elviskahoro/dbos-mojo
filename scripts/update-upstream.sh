#!/usr/bin/env bash
# Pull the latest dbos-inc/dbos-transact-py into vendor/dbos-transact-py as a real git subtree merge
# (upstream history is kept; local changes under the prefix, if any, are merged).
#   scripts/update-upstream.sh              # latest main
#   UPSTREAM_REF=v2.0.0 scripts/update-upstream.sh
# Needs `git subtree` (contrib; https://github.com/git/git/tree/master/contrib/subtree).
set -euo pipefail
cd "$(dirname "$0")/.."
UP="${UPSTREAM_URL:-https://github.com/dbos-inc/dbos-transact-py.git}"
REF="${UPSTREAM_REF:-main}"
git subtree pull --prefix=vendor/dbos-transact-py "$UP" "$REF" -m "chore: pull dbos-transact-py $REF into vendor/dbos-transact-py"
