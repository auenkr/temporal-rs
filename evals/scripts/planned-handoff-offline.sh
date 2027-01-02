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
export EVALS_HANDOFF_OFFLINE="$first" EVALS_MIXED_HELD_UPDATE=true EVALS_GAP_HISTORY=true
export MIGRATION_FRONTEND=true CHASM_BUSINESS_IDS=true
export DYNAMIC_CONFIG=config/session-drain-slow.yaml
log="$RUNNER_TEMP/planned-handoff-offline.log"
../bin/evals namespace-smoke | tee "$log"
expect() { test "$(grep -c "$2" "$log")" = "$1" || { echo "expected $1 lines: $2" >&2; exit 1; }; }
second=history
if [[ $first == history ]]; then second=matching; fi
expect 1 "^Handoff offline outage=1 service=$first "
expect 1 "^Handoff offline outage=2 service=$second "
expect 2 '^Handoff refused .* sends=0$'
expect 2 '^Handoff offline probe phase="between" live=false .* heartbeats=24 dead_tokens=72 unmoved=24$'
expect 2 '^Handoff offline probe phase="between" live=true .* heartbeats=0 dead_tokens=24 unmoved=12$'
for phase in 'matching offline' after; do
  expect 2 "^Handoff offline probe phase=\"$phase\" live=false .* heartbeats=24 dead_tokens=72 unmoved=0\$"
  expect 2 "^Handoff offline probe phase=\"$phase\" live=true .* heartbeats=0 dead_tokens=24 unmoved=0\$"
done
expect 2 '^Handoff offline workflow cancellation live=false .* requested=12 '
expect 2 '^Handoff offline workflow cancellation live=true .* requested=6 '
for slot in 'first offline' between 'second offline'; do
  expect 2 "^Handoff offline delivery due=\"$slot\" live=false .* deliveries=24 early=0 "
  expect 2 "^Handoff offline delivery due=\"$slot\" live=true .* deliveries=6 early=0 "
done
expect 2 '^Handoff offline delivery due="after" live=false .* deliveries=12 early=0 '
expect 2 '^Handoff offline delivery due="after" live=true .* deliveries=3 early=0 '
expect 2 '^Handoff offline effects live=false .* runs=24 deliveries=180 started_events=84 completed_events=48 exhausted_events=36 canceled_workflows=12$'
expect 2 '^Handoff offline effects live=true .* runs=24 deliveries=45 started_events=18 completed_events=9 exhausted_events=9 canceled_workflows=6$'
expect 2 '^Handoff offline rebinds live=true '
# Both Frontends keep polls open while Matching is replaced.
expect 4 '^Handoff offline pollers .* interrupted_polls=map\[\] '
expect 2 '^Handoff offline History redial frontend='
expect 1 "^Handoff offline sequential verified first=$first runs=96 "
expect 1 "^Handoff History replaced=1 owner=$final\$"
