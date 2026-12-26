#!/usr/bin/env bash
# Run Go's suites and require all three Go/Rust registry comparisons to execute.
set -euo pipefail
repo=$(cd "$(dirname "$0")/../.." && pwd)
"$repo/rust/crates/temporal-persistence-interop/go/run.sh" "${1:?database required}" 2>&1 | tee test.log
for suite in TestRustNamespaceRegistry TestRustClusterMetadata TestRustSearchAttributes TestRustVisibilityCamelCursor; do
  grep -q "^--- PASS: $suite " test.log || {
    echo "Missing successful comparison: $suite" >&2
    exit 1
  }
done
