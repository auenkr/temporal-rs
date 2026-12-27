set -euo pipefail

[[ ${GITHUB_ACTIONS:-} == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 && $SQL_USER == temporal ]]
[[ $FRONTEND_IMPL == go && $MATCHING_IMPL == go && $WORKER_IMPL == go ]]
export EVALS_SCENARIO=$1
case "$EVALS_SCENARIO" in
  history_activity_admin|history_activity_by_id|history_activity_terminal|history_activity_validity) ;;
  *) exit 2 ;;
esac
dir="../results/$EVALS_SCENARIO"
mkdir -p "$dir"
for side in go rust; do
  export HISTORY_IMPL=$side
  export DBNAME="temporal_${EVALS_SCENARIO}_${side}"
  export VISIBILITY_DBNAME="temporal_visibility_${EVALS_SCENARIO}_${side}"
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
  case "$EVALS_SCENARIO" in
    history_activity_admin) expected="go $side" ;;
    history_activity_by_id|history_activity_validity) expected="go $side go" ;;
    history_activity_terminal) expected=go ;;
  esac
  actual=$(awk '/^history takeover impl=/ {sub(/^impl=/,"",$3); print $3}' "$dir/$side.log" | paste -sd ' ' -)
  if [[ $actual != "$expected" ]]; then
    echo "Unexpected takeover sequence: '$actual', expected '$expected'" >&2
    exit 1
  fi
done
if [[ $EVALS_SCENARIO == history_activity_validity ]]; then
  for side in go rust; do
    grep '^activity validity stage=' "$dir/$side.log" > "$dir/$side-probes.log"
    test "$(wc -l < "$dir/$side-probes.log")" -eq 27
  done
  diff -u "$dir/go-probes.log" "$dir/rust-probes.log"
fi
../bin/evals compare "$dir/go.json" "$dir/rust.json" | tee "$dir/comparison.md" >> "$GITHUB_STEP_SUMMARY"
