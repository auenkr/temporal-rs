#!/usr/bin/env bash
# Runs Go's persistence suites against the Rust stores.
#
# usage: run.sh <postgresql|mysql|sqlite> [go test arguments]
# RUST_STORE_SERVER is the temporal-persistence-interop binary.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../.." && pwd)
target=$repo/go/common/persistence/tests
overlay=$(mktemp)
trap 'rm -f "$overlay"' EXIT

# The overlay adds our files to Go's test package without touching the submodule.
{
  printf '{"Replace":{'
  separator=
  for file in "$here"/*_test.go "$repo"/evals/history/testdata/persistence/*_test.go; do
    printf '%s"%s":"%s"' "$separator" "$target/$(basename "$file")" "$file"
    separator=,
  done
  printf ',"%s":"%s"' "$repo/go/common/persistence/sql/execution.go" "$RUNNER_TEMP/probe-execution.go"
  printf '}}'
} >"$overlay"

export RUST_STORE_DB=$1
shift
cd "$repo/go"
# The skipped subtests write an encoding that the Rust types cannot hold. TestRustUnknownEncoding
# covers the read side.
go test -overlay "$overlay" -tags disable_grpc_modules,test_dep -count 1 -timeout 40m -v \
  -run '^TestRust' -skip '^TestRustStores$/.*/^QueueV2$/^InvalidEncodingFor' "$@" \
  ./common/persistence/tests/
