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
export EVALS_HANDOFF_DUE="$first" EVALS_MIXED_HELD_UPDATE=true EVALS_GAP_HISTORY=true
export MIGRATION_FRONTEND=true CHASM_BUSINESS_IDS=true
export DYNAMIC_CONFIG=config/session-loss.yaml
log="$RUNNER_TEMP/planned-handoff-due.log"
../bin/evals namespace-smoke | tee "$log"
expect() { test "$(grep -c "$2" "$log")" = "$1" || { echo "expected $1 lines: $2" >&2; exit 1; }; }
expect 4 '^Handoff refused .* sends=0$'
expect 1 '^Handoff due refused held workflow tasks groups=2$'
for phase in 'before shutdown' between after due released; do
  expect 2 "^Handoff due probe phase=\"$phase\" cancel=false versioned=[a-z]* heartbeats=24 cancel_seen=0 stale_tokens_rejected=36\$"
done
expect 2 '^Handoff due probe phase="before shutdown" cancel=true versioned=[a-z]* heartbeats=72 cancel_seen=0 stale_tokens_rejected=48$'
expect 2 '^Handoff due probe phase="between" cancel=true versioned=[a-z]* heartbeats=72 cancel_seen=[1-9][0-9]* stale_tokens_rejected=48$'
for phase in after due released; do
  expect 2 "^Handoff due probe phase=\"$phase\" cancel=true versioned=[a-z]* heartbeats=72 cancel_seen=72 stale_tokens_rejected=48\$"
done
expect 2 '^Handoff due canceled phase="between" '
expect 2 '^Handoff due canceled phase="after" '
expect 2 '^Handoff due ordinary retries .* runs=24 '
expect 2 '^Handoff due session retries '
expect 2 '^Handoff due verified cancel=false versioned=[a-z]* runs=24 deliveries=96 started_events=60 terminal_events=60$'
expect 2 '^Handoff due verified cancel=true versioned=[a-z]* runs=24 deliveries=144 started_events=96 terminal_events=192$'
expect 1 "^Handoff due sequential verified first=$first runs=96 "
expect 1 "^Handoff History replaced=1 owner=$final\$"
