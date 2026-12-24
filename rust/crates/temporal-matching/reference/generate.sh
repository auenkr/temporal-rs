#!/bin/bash
# Writes the cases for tests/reference.rs with the pinned Go server, which is not changed.
# Usage: generate.sh <output> <seed>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
go=$(cd "$here/../../../../go" && pwd)
output=$(realpath "$1")
jq -n --arg to "$go/service/matching/reference_cases_test.go" \
    --arg activity "$go/service/matching/activity_reference_test.go" \
    --arg activitySource "$go/../evals/testdata/matching/activity_test.go" \
    --arg stats "$go/service/matching/stats_reference_test.go" \
    --arg source "$go/../evals/testdata/matching/stats_test.go" \
    --arg from "$here/reference_cases_test.go" \
    '{Replace: {($to): $from, ($stats): $source, ($activity): $activitySource}}' > "$output.overlay.json"
cd "$go"
REFERENCE_CASES=$output REFERENCE_SEED=$2 go test -tags test_dep -vet=off -count=1 -v \
    -overlay "$output.overlay.json" -run '^TestReferenceCases$' ./service/matching
