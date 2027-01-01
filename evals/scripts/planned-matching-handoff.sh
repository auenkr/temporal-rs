#!/usr/bin/env bash
# Run from evals/ after disposable schema setup and server builds.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${SQL_HOST:-} == 127.0.0.1 &&
   ${DBNAME:-} == temporal_business_ids && ${VISIBILITY_DBNAME:-} == temporal_visibility_business_ids ]]
case "${1:-}" in
  control) export EVALS_FIXED_MATCHING=go EVALS_SHUTDOWN_CONTROL=true ;;
  go|rust) export EVALS_FIXED_MATCHING="$1" EVALS_SHUTDOWN_CONTROL=false ;;
  *) echo 'expected control, go or rust' >&2; exit 2 ;;
esac
# History stays fixed throughout. It defaults to Go.
history="${2:-go}"
case "$history" in
  go) export CHASM_RUST_HISTORY=false ;;
  rust) export CHASM_RUST_HISTORY=true ;;
  *) echo 'expected go or rust History' >&2; exit 2 ;;
esac
export EVALS_PLANNED_HANDOFF=true EVALS_MIXED_HELD_UPDATE=true EVALS_GAP_HISTORY=true
export MIGRATION_FRONTEND=true CHASM_BUSINESS_IDS=true
export DYNAMIC_CONFIG=config/session-loss.yaml
../bin/evals namespace-smoke | tee "$RUNNER_TEMP/planned-handoff.log"
test "$(grep -c '^Handoff refused .* sends=0$' "$RUNNER_TEMP/planned-handoff.log")" = 1
test "$(grep -c '^Handoff verified ' "$RUNNER_TEMP/planned-handoff.log")" = 1
test "$(grep -c "^Handoff History $history unchanged " "$RUNNER_TEMP/planned-handoff.log")" = 1
