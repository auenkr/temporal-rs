#!/usr/bin/env bash
# Run from evals/ after disposable schema setup and server builds.
# Arguments: initial Matching (control, go or rust) and initial History (go or rust).
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${SQL_HOST:-} == 127.0.0.1 &&
   ${DBNAME:-} == temporal_business_ids && ${VISIBILITY_DBNAME:-} == temporal_visibility_business_ids ]]
history="${2:-go}"
case "${1:-}/$history" in
  control/go) export EVALS_FIXED_MATCHING=go EVALS_SHUTDOWN_CONTROL=true ;;
  go/go|go/rust|rust/go|rust/rust) export EVALS_FIXED_MATCHING="$1" EVALS_SHUTDOWN_CONTROL=false ;;
  *) echo 'expected control go, or go|rust Matching with go|rust History' >&2; exit 2 ;;
esac
export CHASM_RUST_HISTORY=false
if [[ $history == rust ]]; then export CHASM_RUST_HISTORY=true; fi
export EVALS_HANDOFF_HISTORY=true EVALS_MIXED_HELD_UPDATE=true EVALS_GAP_HISTORY=true
export MIGRATION_FRONTEND=true CHASM_BUSINESS_IDS=true
export DYNAMIC_CONFIG=config/session-loss.yaml
log="$RUNNER_TEMP/planned-handoff-history.log"
../bin/evals namespace-smoke | tee "$log"
expect() { test "$(grep -c "$2" "$log")" = "$1" || { echo "expected $1 lines: $2" >&2; exit 1; }; }
# Two groups, each refused before and after the History replacement.
expect 4 '^Handoff refused .* sends=0$'
expect 4 '^Handoff activities refused .* sends=0$'
expect 1 '^Handoff stranded '
expect 1 '^Handoff active matching='
expect 2 '^Handoff activities verified versioned=false runs=16 ordinary=16 session=16$'
expect 2 '^Handoff activities verified versioned=true runs=16 ordinary=16 session=16$'
expect 1 '^Handoff activities verified versioned=false runs=2 ordinary=2 session=2$'
expect 1 '^Handoff activities verified versioned=true runs=2 ordinary=2 session=2$'
expect 1 '^Handoff sequential verified runs=68 activities=136 '
expect 1 "^Handoff History replaced=2 owner=$history\$"
