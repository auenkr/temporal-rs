#!/usr/bin/env bash
# Checks that both servers print the same configuration for every file in go/config.
# Usage: compare-render-config.sh <output directory>. Needs GO_SERVER and RUST_SERVER.
set -euo pipefail

out=$1
mkdir -p "$out"
root=$(git rev-parse --show-toplevel)
total=0
failed=0

check() {
  local name=$1
  shift
  local go_code=0 rust_code=0
  "$GO_SERVER" "$@" render-config >"$out/$name.go" 2>"$out/$name.go.stderr" || go_code=$?
  "$RUST_SERVER" "$@" render-config >"$out/$name.rust" 2>"$out/$name.rust.stderr" || rust_code=$?
  total=$((total + 1))
  if [ "$go_code" != "$rust_code" ]; then
    echo "$name: Go exits with $go_code, Rust with $rust_code"
    tail -n 3 "$out/$name.go.stderr" "$out/$name.rust.stderr"
    failed=$((failed + 1))
  elif ! diff -u "$out/$name.go" "$out/$name.rust"; then
    failed=$((failed + 1))
  else
    echo "$name: same (exit $go_code, $(wc -l <"$out/$name.go") lines)"
  fi
}

for file in "$root"/go/config/*.yaml; do
  name=$(basename "$file" .yaml)
  check "$name" --config "$root/go/config" --env "$name"
done
check missing --config "$root/go/config" --env missing

echo "$total configurations, $failed different"
[ "$total" -gt 10 ] && [ "$failed" = 0 ]
