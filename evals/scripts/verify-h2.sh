#!/usr/bin/env bash
# Reconstruct the vendored runtime from the upstream Git revision. Run in Actions.
set -euo pipefail
upstream=d1a9b403a6fc180c47e720274ad8f819d5187716
vendor="$GITHUB_WORKSPACE/rust/vendor/h2"
repo=$(mktemp -d "$RUNNER_TEMP/h2.XXXXXXXX")
git init -q "$repo"
git -C "$repo" fetch --depth=1 --no-tags https://github.com/hyperium/h2.git "$upstream"
test "$(git -C "$repo" rev-parse FETCH_HEAD)" = "$upstream"
git -C "$repo" checkout -q FETCH_HEAD -- Cargo.toml README.md LICENSE src
git -C "$repo" apply --check "$vendor/upstream.patch"
git -C "$repo" apply "$vendor/upstream.patch"
# Disallow patching the license, README or any other library module.
git -C "$repo" add -A
test "$(git -C "$repo" diff --cached --name-only FETCH_HEAD -- Cargo.toml LICENSE README.md src)" = $'Cargo.toml\nsrc/server.rs'
# Compare tracked content and modes, including any newly introduced files.
for path in src Cargo.toml LICENSE README.md; do
  expected=$(git -C "$repo" rev-parse "$(git -C "$repo" write-tree):$path")
  actual=$(git rev-parse "HEAD:rust/vendor/h2/$path")
  echo "$path expected=$expected actual=$actual"
  test "$actual" = "$expected"
done
# The vendored crate must contain no additional build scripts or other inputs.
test "$(git ls-tree --name-only HEAD:rust/vendor/h2)" = $'Cargo.toml\nLICENSE\nREADME.md\nTEMPORAL.md\nsrc\nupstream.patch'
