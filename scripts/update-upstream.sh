#!/usr/bin/env bash
# Update vendor/dbos-transact-py to the latest upstream commit, as one squashed commit (like
# `git subtree pull --squash`, without needing git-subtree). The imported commit is in
# vendor/dbos-transact-py/.upstream-sha.
#   scripts/update-upstream.sh                       # latest main of dbos-inc/dbos-transact-py
#   UPSTREAM_REF=v2.0.0 scripts/update-upstream.sh   # a tag or branch
set -euo pipefail
cd "$(dirname "$0")/.."
UP="${UPSTREAM_URL:-https://github.com/dbos-inc/dbos-transact-py.git}"
REF="${UPSTREAM_REF:-main}"
PREFIX=vendor/dbos-transact-py
if ! git diff --quiet || ! git diff --cached --quiet; then echo "working tree not clean" >&2; exit 1; fi
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
git clone -q --depth 1 --branch "$REF" "$UP" "$tmp/src"
sha="$(git -C "$tmp/src" rev-parse HEAD)"
old="$(cat "$PREFIX/.upstream-sha" 2>/dev/null || true)"
if [ "$old" = "$sha" ]; then echo "already at $sha"; exit 0; fi
git rm -rq --ignore-unmatch "$PREFIX"; rm -rf "$PREFIX"; mkdir -p "$PREFIX"
git -C "$tmp/src" archive HEAD | tar -x -C "$PREFIX"
echo "$sha" > "$PREFIX/.upstream-sha"
git add "$PREFIX"
msg="chore: vendor dbos-transact-py at ${sha:0:12}"
[ -n "$old" ] && msg="chore: update vendored dbos-transact-py ${old:0:12}..${sha:0:12}"$'\n\n'"Changes: ${UP%.git}/compare/${old}...${sha}"
git commit -q -m "$msg"
echo "$msg" | head -1
