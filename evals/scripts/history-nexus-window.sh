set -euo pipefail

[[ ${GITHUB_ACTIONS:-} == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 && $SQL_USER == temporal ]]
[[ $FRONTEND_IMPL == go && $MATCHING_IMPL == go && $WORKER_IMPL == go ]]
[[ $1 == nexus_completion || $1 == nexus_chasm ]]
export EVALS_SCENARIO=$1 NEXUS_WINDOW=true
dir="../results/$EVALS_SCENARIO"
mkdir -p "$dir"
export RESULTS="$(realpath "$dir")"
method=CompleteNexusOperation
negative=InvalidArgument
if [[ $1 == nexus_chasm ]]; then method+=Chasm; negative=Unimplemented; fi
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
  expected="go $side go $side"
  actual=$(awk '/^history takeover impl=/ {sub(/^impl=/,"",$3); print $3}' "$dir/$side.log" | paste -sd ' ' -)
  if [[ $actual != "$expected" ]]; then
    echo "Unexpected takeover sequence: '$actual', expected '$expected'" >&2
    exit 1
  fi
  test "$(grep -c '^verified .* and duplicate rejection after Go reload' "$dir/$side.log")" -eq 3
  jq -es --arg method "/temporal.server.api.historyservice.v1.HistoryService/$method" --arg negative "$negative" '
    length == 15 and all(.[]; .method == $method and .peer == "127.0.0.1:7234" and (if .code == "OK" then .message == "" else (.message | length) > 0 end)) and
    map(.code) == [range(3) | $negative,"NotFound","NotFound","OK","NotFound"]
  ' "$dir/history-baseline/$side/calls.jsonl"
done
diff -u "$dir/history-baseline/go/calls.jsonl" "$dir/history-baseline/rust/calls.jsonl"
../bin/evals compare "$dir/go.json" "$dir/rust.json" | tee "$dir/comparison.md" >> "$GITHUB_STEP_SUMMARY"
