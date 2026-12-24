#!/bin/bash
# Lets Go and Rust backlogs take turns on a database, with the pinned Go server, which is not changed.
# Usage: backlog_interop.sh <postgresql|mysql|sqlite> <test binary of temporal-matching>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
go=$(cd "$here/../../../../go" && pwd)
binary=$(realpath "$2")
overlay=$(mktemp)
trap 'rm -f "$overlay"' EXIT
jq -n --arg to "$go/service/matching/backlog_interop_test.go" \
    --arg from "$here/backlog_interop_test.go" '{Replace: {($to): $from}}' > "$overlay"
cd "$go"
BACKLOG_DB=$1 BACKLOG_NODE_BINARY=$binary go test -tags disable_grpc_modules,test_dep -vet=off \
    -count=1 -timeout 20m -v -overlay "$overlay" -run '^TestBacklogInterop$' ./service/matching
