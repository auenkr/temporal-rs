set -euo pipefail

[[ ${GITHUB_ACTIONS:-} == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 && $SQL_USER == temporal ]]
[[ $FRONTEND_IMPL == go && $MATCHING_IMPL == go && $WORKER_IMPL == go ]]
export EVALS_SCENARIO=history_activity_failure_limits
records=28
if [[ ${1:-} == overdue_poll ]]; then
  export EVALS_SCENARIO=history_activity_overdue_poll
  records=4
elif [[ ${1:-} == overdue ]]; then
  export EVALS_SCENARIO=history_activity_overdue
  records=4
elif [[ ${1:-} == expiration ]]; then
  export EVALS_SCENARIO=history_activity_expiration
  records=14
elif [[ ${1:-} == duration ]]; then
  export EVALS_SCENARIO=history_activity_duration
  records=16
elif [[ ${1:-} == shortened ]]; then
  export EVALS_SCENARIO=history_activity_shortened
  records=10
elif [[ ${1:-} == final ]]; then
  export EVALS_SCENARIO=history_activity_final_failure
  records=12
elif [[ ${1:-} == timeout ]]; then
  export EVALS_SCENARIO=history_activity_timeout_retention
  records=12
elif [[ ${1:-} == timeout_first ]]; then
  export EVALS_SCENARIO=history_activity_timeout_first
  records=18
elif [[ ${1:-} == paused ]]; then
  export EVALS_SCENARIO=history_activity_paused_final
  records=20
elif [[ ${1:-} == enabled ]]; then
  export EVALS_SCENARIO=history_activity_paused_stamp
  records=20
fi
dir="../results/$EVALS_SCENARIO"
mkdir -p "$dir"
[[ $DYNAMIC_CONFIG == config/activity-failure-limits.yaml ]]
cp "$DYNAMIC_CONFIG" "$dir/config.yaml"
if [[ ${1:-} == overdue_poll ]]; then
  printf '\nmatching.numTaskqueueReadPartitions:\n  - value: 1\nmatching.numTaskqueueWritePartitions:\n  - value: 1\nmatching.longPollExpirationInterval:\n  - value: 5s\n' >> "$dir/config.yaml"
  export DYNAMIC_CONFIG="$dir/config.yaml"
fi
if [[ ${1:-} == timeout_first ]]; then
  cp config/activity-timeout-first.yaml "$dir/config.yaml"
  export DYNAMIC_CONFIG="$dir/config.yaml"
fi
if [[ ${1:-} == enabled ]]; then
  printf '\nsystem.enableActivityRetryStampIncrement:\n  - value: true\n' >> "$dir/config.yaml"
  export DYNAMIC_CONFIG="$dir/config.yaml"
fi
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
  if [[ ${1:-} == overdue || ${1:-} == overdue_poll ]]; then
    expected="$side go"
  fi
  if [[ ${1:-} == overdue_poll ]]; then
    test "$(grep -c '^overdue outcome=' "$dir/$side.log")" -eq 1
    grep '^overdue outcome=' "$dir/$side.log" | sed "s/^/$side: /" >> "$GITHUB_STEP_SUMMARY"
  fi
  actual=$(awk '/^history takeover impl=/ {sub(/^impl=/,"",$3); print $3}' "$dir/$side.log" | paste -sd ' ' -)
  if [[ $actual != "$expected" ]]; then
    echo "Unexpected takeover sequence: '$actual', expected '$expected'" >&2
    exit 1
  fi
  grep '^failure limit ' "$dir/$side.log" > "$dir/$side-probes.log"
  test "$(wc -l < "$dir/$side-probes.log")" -eq "$records"
done
diff -u "$dir/go-probes.log" "$dir/rust-probes.log"
if [[ ${1:-} == enabled ]]; then
  for side in go rust; do
    diff -u <(sed -E 's/ stamp=[0-9]+$//' "../results/history_activity_paused_final/$side-probes.log") \
            <(sed -E 's/ stamp=[0-9]+$//' "$dir/$side-probes.log")
  done
fi
../bin/evals compare "$dir/go.json" "$dir/rust.json" | tee "$dir/comparison.md" >> "$GITHUB_STEP_SUMMARY"
