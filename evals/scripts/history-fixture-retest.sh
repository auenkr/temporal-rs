#!/usr/bin/env bash
set -euo pipefail
[[ $GITHUB_ACTIONS == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 ]]
[[ $(git -C ../go rev-parse HEAD) == 6f1263af4e13f70502187053004d4680d582e043 ]]

run_side() {
  export HISTORY_IMPL=$1
  export DBNAME="${EVALS_SCENARIO}_${HISTORY_IMPL}"
  export VISIBILITY_DBNAME="${DBNAME}_visibility"
  bash scripts/setup-postgres.sh "$DBNAME" "$VISIBILITY_DBNAME" > "$dir/$1-schema.txt" 2>&1 || return 1
  timeout -k 30s 5m ../bin/evals run -label "$1" -iterations 1 -out "$dir/$1.json" -logs "$dir/$1" 2>&1 | tee "$dir/$1.trace" || return 1
  jq -e --arg side "$1" --arg go "$(realpath "$GO_SERVER")" --arg rust "$(realpath "$RUST_SERVER")" '
    .status == "passed" and (.scenarios | map(.name)) == [env.EVALS_SCENARIO] and
    (.services | keys) == ["frontend","history","matching","worker"] and
    ([.services[].pid] | unique | length) == 4 and
    (.services | to_entries | all(.[]; (if .key == "history" then $side else "go" end) as $impl |
      .value.impl == $impl and .value.pid > 0 and .value.executable == (if $impl == "go" then $go else $rust end)))
  ' "$dir/$1.json"
}

failed=0
for scenario in task_validity completion_order verify_child record_child sticky_loss sticky_roundtrip task_refresh sticky_reset mutable_poll remove_signal signal_with_start schedule_task update_close; do
  export EVALS_SCENARIO="history_$scenario"
  export DYNAMIC_CONFIG=config/matrix.yaml
  if [[ $scenario == mutable_poll ]]; then
    export DYNAMIC_CONFIG=config/history-mutable-poll.yaml
  fi
  dir="../results/$EVALS_SCENARIO"
  mkdir -p "$dir"
  echo "::group::$EVALS_SCENARIO"
  pair=0
  for side in go rust; do
    if ! run_side "$side"; then
      echo "::error::$EVALS_SCENARIO $side failed"
      pair=1
    fi
  done
  if (( pair == 0 )); then
    ../bin/evals compare "$dir/go.json" "$dir/rust.json" 2>&1 | tee "$dir/compare.txt" || pair=1
  fi
  echo '::endgroup::'
  echo "- $EVALS_SCENARIO: exit $pair" >> "$GITHUB_STEP_SUMMARY"
  failed=$((failed | pair))
done
exit "$failed"
