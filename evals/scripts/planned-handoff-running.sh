#!/usr/bin/env bash
# Run from evals/ after disposable schema setup and server builds.
# Arguments: initial Matching (control, go or rust), initial History (go or
# rust), and the service replaced first (matching or history).
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${SQL_HOST:-} == 127.0.0.1 &&
   ${DBNAME:-} == temporal_business_ids && ${VISIBILITY_DBNAME:-} == temporal_visibility_business_ids ]]
history="${2:-go}" first="${3:-matching}"
case "${1:-}/$history/$first" in
  control/go/matching|control/go/history) export EVALS_FIXED_MATCHING=go EVALS_SHUTDOWN_CONTROL=true final=go ;;
  go/go/matching|go/go/history|rust/go/matching|rust/go/history) export EVALS_FIXED_MATCHING="$1" EVALS_SHUTDOWN_CONTROL=false final=rust ;;
  go/rust/matching|go/rust/history|rust/rust/matching|rust/rust/history) export EVALS_FIXED_MATCHING="$1" EVALS_SHUTDOWN_CONTROL=false final=go ;;
  *) echo 'expected control go, or go|rust Matching with go|rust History, then matching|history' >&2; exit 2 ;;
esac
export CHASM_RUST_HISTORY=false
if [[ $history == rust ]]; then export CHASM_RUST_HISTORY=true; fi
export EVALS_HANDOFF_RUNNING="$first" EVALS_MIXED_HELD_UPDATE=true EVALS_GAP_HISTORY=true
export MIGRATION_FRONTEND=true CHASM_BUSINESS_IDS=true
export DYNAMIC_CONFIG=config/session-loss.yaml
log="$RUNNER_TEMP/planned-handoff-running.log"
../bin/evals namespace-smoke | tee "$log"
expect() { test "$(grep -c "$2" "$log")" = "$1" || { echo "expected $1 lines: $2" >&2; exit 1; }; }
expect 2 '^Handoff refused .* sends=0$'
expect 2 '^Handoff running refused cases=8 sends=0$'
expect 2 '^Handoff running heartbeats phase="before shutdown" accepted=48 rejected_failed_attempts=32$'
expect 2 '^Handoff running heartbeats phase="stranded" accepted=48 rejected_failed_attempts=32$'
expect 2 '^Handoff running heartbeats phase="released" accepted=32 rejected_failed_attempts=32$'
for id in started-plain started-session canceling-session; do
  expect 2 "^Handoff running original token finished activity=$id runs=16 duplicates_rejected=16\$"
done
expect 1 "^Handoff running stranded first=$first "
expect 1 '^Handoff running verified versioned=false runs=16 retries=32 '
expect 1 '^Handoff running verified versioned=true runs=16 retries=32 '
expect 1 "^Handoff running sequential verified first=$first runs=32 activities=256 "
expect 1 "^Handoff History replaced=1 owner=$final\$"
