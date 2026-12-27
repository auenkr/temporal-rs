set -euo pipefail

[[ ${GITHUB_ACTIONS:-} == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 && $SQL_USER == temporal ]]
[[ $FRONTEND_IMPL == go && $MATCHING_IMPL == go && $WORKER_IMPL == go ]]
export EVALS_SCENARIO="$1"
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
  expected=go
  if [[ $EVALS_SCENARIO == history_workflow_pause ]]; then expected="go $side"; fi
  actual=$(awk '/^history takeover impl=/ {sub(/^impl=/,"",$3); print $3}' "$dir/$side.log" | paste -sd ' ' -)
  if [[ $actual != "$expected" ]]; then
    echo "Unexpected takeover sequence: '$actual', expected '$expected'" >&2
    exit 1
  fi
  grep '^{.*"peer":"127.0.0.1:7234"' "$dir/$side.log" | jq -c 'select(.method | startswith("/temporal.server.api.historyservice.v1.HistoryService/"))' > "$dir/$side.jsonl"
  case $EVALS_SCENARIO in
    history_wft_failure)
      grep '^wft failure stage=' "$dir/$side.log" > "$dir/$side-probes.log"
      test "$(wc -l < "$dir/$side-probes.log")" -eq 10
      jq -se 'length==6 and all(.[]; .method|endswith("/RespondWorkflowTaskFailed")) and map(.code)==["InvalidArgument","OK","NotFound","NotFound","OK","NotFound"]' "$dir/$side.jsonl" ;;
    history_workflow_pause)
      grep '^workflow pause round=' "$dir/$side.log" > "$dir/$side-probes.log"
      test "$(wc -l < "$dir/$side-probes.log")" -eq 22
      jq -se 'length==16 and (map(select(.method|endswith("/PauseWorkflowExecution")))|length)==10 and (map(select(.method|endswith("/UnpauseWorkflowExecution")))|length)==6' "$dir/$side.jsonl" ;;
    history_direct_reset)
      grep '^reset request=' "$dir/$side.log" | cut -d ' ' -f 7- > "$dir/$side-probes.log"
      test "$(wc -l < "$dir/$side-probes.log")" -eq 4
      jq -se 'length==18 and all(.[]; .method|endswith("/ResetWorkflowExecution")) and (map(select(.code=="OK"))|length)==8' "$dir/$side.jsonl" ;;
  esac
done
diff -u "$dir/go.jsonl" "$dir/rust.jsonl"
diff -u "$dir/go-probes.log" "$dir/rust-probes.log"
../bin/evals compare "$dir/go.json" "$dir/rust.json" | tee "$dir/comparison.md" >> "$GITHUB_STEP_SUMMARY"
