set -euo pipefail

[[ ${GITHUB_ACTIONS:-} == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 && $SQL_USER == temporal ]]
[[ $FRONTEND_IMPL == go && $MATCHING_IMPL == go && $WORKER_IMPL == go ]]
[[ $# == 1 ]] || exit 2
mode=$1
unset EVALS_RETRY_STAMP
export DYNAMIC_CONFIG=config/matrix.yaml
case "$mode" in
  reset_token) export EVALS_SCENARIO=history_activity_reset_token EVALS_RETRY_STAMP=false ;;
  public) export EVALS_SCENARIO=history_activity_force_public ;;
  validity) export EVALS_SCENARIO=history_activity_validity DYNAMIC_CONFIG=config/pause.yaml ;;
  retry_default) export EVALS_SCENARIO=history_pause_heartbeat EVALS_RETRY_STAMP=false ;;
  retry_increment) export EVALS_SCENARIO=history_pause_heartbeat EVALS_RETRY_STAMP=true DYNAMIC_CONFIG=config/activity-retry-stamp.yaml ;;
  *) exit 2 ;;
esac
dir="../results/$mode"
mkdir -p "$dir"
echo "### $mode: $EVALS_SCENARIO ($DYNAMIC_CONFIG)" | tee "$dir/config.md" >> "$GITHUB_STEP_SUMMARY"
for side in go rust; do
  export HISTORY_IMPL=$side
  export DBNAME="temporal_${mode}_${side}"
  export VISIBILITY_DBNAME="temporal_visibility_${mode}_${side}"
  bash scripts/setup-postgres.sh "$DBNAME" "$VISIBILITY_DBNAME"
  ../bin/evals run -label "$side" -iterations 1 -out "$dir/$side.json" -logs "$dir/$side-logs" 2>&1 | tee "$dir/$side.log"
  jq -e --arg sha "$GITHUB_SHA" --arg scenario "$EVALS_SCENARIO" --arg side "$side" --arg go "$(realpath "$GO_SERVER")" --arg rust "$(realpath "$RUST_SERVER")" '
    .commit == $sha and .status == "passed" and (.scenarios | map(.name)) == [$scenario] and
    .scenarios[0].status == "passed" and (.scenarios[0].latencies_ms | length) == 1 and
    (.services | keys) == ["frontend","history","matching","worker"] and
    ([.services[].pid] | unique | length) == 4 and
    (.services | to_entries | all(.[]; (if .key == "history" then $side else "go" end) as $impl |
      .value.impl == $impl and .value.pid > 0 and .value.executable == (if $impl == "go" then $go else $rust end)))
  ' "$dir/$side.json"
  expected="go $side go"
  case "$mode" in
    reset_token)
      grep '^reset token ' "$dir/$side.log" > "$dir/$side-probes.log"
      test "$(wc -l < "$dir/$side-probes.log")" -eq 4
      test "$(grep -c '^retry safety rejected=' "$dir/$side.log")" -eq 4
      grep -E '^(reset token |retry safety rejected=)' "$dir/$side.log" | sed "s/^/$side: /" >> "$GITHUB_STEP_SUMMARY" ;;
    public) expected=go ;;
    validity)
      grep '^activity validity stage=' "$dir/$side.log" > "$dir/$side-probes.log"
      test "$(wc -l < "$dir/$side-probes.log")" -eq 27 ;;
    retry_*)
      grep '^retry safety ' "$dir/$side.log" > "$dir/$side-probes.log"
      test "$(grep -c '^retry safety rejected=' "$dir/$side-probes.log")" -eq 8 ;;
  esac
  actual=$(awk '/^history takeover impl=/ {sub(/^impl=/,"",$3); print $3}' "$dir/$side.log" | paste -sd ' ' -)
  if [[ $actual != "$expected" ]]; then
    echo "Unexpected takeover sequence: '$actual', expected '$expected'" >&2
    exit 1
  fi
done
if [[ $mode != public ]]; then
  diff -u "$dir/go-probes.log" "$dir/rust-probes.log"
fi
../bin/evals compare "$dir/go.json" "$dir/rust.json" | tee "$dir/comparison.md" >> "$GITHUB_STEP_SUMMARY"
