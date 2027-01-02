#!/usr/bin/env bash
# Run from evals/ after disposable schema setup and server builds.
# Arguments: Matching (control, go or rust) and History (go or rust). A control
# uses only Go services. Nothing is replaced here.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${SQL_HOST:-} == 127.0.0.1 &&
   ${DBNAME:-} == temporal_business_ids && ${VISIBILITY_DBNAME:-} == temporal_visibility_business_ids ]]
case "${1:-}/${2:-}" in
  control/go) export EVALS_FIXED_MATCHING=go EVALS_SHUTDOWN_CONTROL=true ;;
  go/go|go/rust|rust/go|rust/rust) export EVALS_FIXED_MATCHING="$1" EVALS_SHUTDOWN_CONTROL=false ;;
  *) echo 'expected control go, or go|rust Matching with go|rust History' >&2; exit 2 ;;
esac
export CHASM_RUST_HISTORY=false
if [[ $2 == rust ]]; then export CHASM_RUST_HISTORY=true; fi
export EVALS_HANDOFF_SLOW_START=true EVALS_MIXED_HELD_UPDATE=true EVALS_GAP_HISTORY=true
export MIGRATION_FRONTEND=true CHASM_BUSINESS_IDS=true
export DYNAMIC_CONFIG=config/session-drain-slow.yaml
log="$RUNNER_TEMP/planned-handoff-offline.log"
../bin/evals namespace-smoke | tee "$log"
expect() { test "$(grep -c "$2" "$log")" = "$1" || { echo "expected $1 lines: $2" >&2; exit 1; }; }
# Runs that wait behind a held one on the same shard. Within the shorter hold no
# server may start them for a caller that has left. Beyond two seconds Go loses
# one now and then, when a hold ends during a repeated write.
expect 1 '^Handoff slow starts .* hold_ms=1500 held=false runs=4 completed=4 lost=0 '
expect 1 '^Handoff slow starts .* hold_ms=4000 held=false runs=4 completed=4 '
expect 2 '^Handoff slow starts .* held=true runs=4 completed=4 '
