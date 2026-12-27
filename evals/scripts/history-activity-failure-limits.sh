set -euo pipefail

[[ ${GITHUB_ACTIONS:-} == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 && $SQL_USER == temporal ]]
[[ $FRONTEND_IMPL == go && $MATCHING_IMPL == go && $WORKER_IMPL == go ]]
if (( $# > 1 )); then
  echo 'Expected at most one activity comparison mode' >&2
  exit 2
fi
sdk_prefix=''
if (( $# == 0 )); then
  export EVALS_SCENARIO=history_activity_failure_limits
  records=28
elif [[ $1 == reset_timer ]]; then
  export EVALS_SCENARIO=history_activity_reset_timer
  records=6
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
elif [[ $1 == sdk_checkpoint || $1 == sdk_checkpoint_clear || $1 == sdk_expiry ]]; then
  sdk_prefix='sdk checkpoint '
  export EVALS_SCENARIO="history_activity_$1"
  case $1 in
    sdk_checkpoint) records=4 ;;
    sdk_checkpoint_clear) records=5 ;;
    sdk_expiry) records=7 ;;
  esac
elif [[ $1 == live_reset ]]; then
  export EVALS_SCENARIO=history_activity_live_reset
  sdk_prefix='live reset '
  records=10
elif [[ $1 == sdk_cause ]]; then
  export EVALS_SCENARIO=history_activity_sdk_cause
  sdk_prefix='sdk cause '
  records=8
elif [[ $1 == reset_token ]]; then
  export EVALS_SCENARIO=history_activity_reset_token EVALS_RETRY_STAMP=false
  records=8
else
  printf 'Unknown activity comparison mode: %q\n' "$1" >&2
  exit 2
fi
dir="../results/$EVALS_SCENARIO"
mkdir -p "$dir"
[[ $DYNAMIC_CONFIG == config/activity-failure-limits.yaml ]]
if [[ ${1:-} == reset_token || -n $sdk_prefix ]]; then
  export DYNAMIC_CONFIG=config/matrix.yaml
fi
cp "$DYNAMIC_CONFIG" "$dir/config.yaml"
if [[ ${1:-} == reset_timer ]]; then
  printf '\nmatching.numTaskqueueReadPartitions:\n  - value: 1\nmatching.numTaskqueueWritePartitions:\n  - value: 1\n' >> "$dir/config.yaml"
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
  if [[ ${1:-} == overdue ]]; then
    expected="$side go"
  elif [[ ${1:-} == reset_token ]]; then
    expected="go $side go"
  fi
  actual=$(awk '/^history takeover impl=/ {sub(/^impl=/,"",$3); print $3}' "$dir/$side.log" | paste -sd ' ' -)
  if [[ $actual != "$expected" ]]; then
    echo "Unexpected takeover sequence: '$actual', expected '$expected'" >&2
    exit 1
  fi
  if [[ -n $sdk_prefix ]]; then
    grep "^$sdk_prefix" "$dir/$side.log" > "$dir/$side-probes.log"
    sed "s/^/$side: /" "$dir/$side-probes.log" >> "$GITHUB_STEP_SUMMARY"
  elif [[ ${1:-} == reset_token ]]; then
    probes="$dir/$side-probes.log"
    grep -E '^(reset token |retry safety rejected=)' "$dir/$side.log" > "$probes"
    for stage in before-reset reset-paused closed-original closed-replacement; do
      grep -Fxq "retry safety rejected=$stage code=NotFound unchanged=true" "$probes"
    done
    grep -Fxq 'reset token phase=0 prior=verified replacement=OK original=OK persisted=original-0' "$probes"
    for phase in 1 2; do
      grep -q "^reset token phase=$phase prior=verified replacement=OK " "$probes"
    done
    grep -Fxq 'reset token completion=OK result=replacement-complete takeover=go' "$probes"
    sed "s/^/$side: /" "$probes" >> "$GITHUB_STEP_SUMMARY"
  else
    grep '^failure limit ' "$dir/$side.log" > "$dir/$side-probes.log"
  fi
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
