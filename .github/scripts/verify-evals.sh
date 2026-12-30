#!/usr/bin/env bash
set -euo pipefail

# The jobs API relabels carried jobs with the current run_attempt. Their
# recorded upload step still names the attempt that actually produced data.
# Require that exact attempt even if its artifact failed or disappeared.
select_attempt() {
  local control=$1 attempt path number
  attempt=$(jq -er --arg lane "$control" '
    [.[] | .jobs[] | select((.name | split(" / ") | last) == $lane)]
    | select(length == 1) | .[0] | select(.conclusion == "success")
    | [.steps[] | select(.name | startswith("Publish evals attempt "))]
    | select(length == 1) | .[0] | select(.conclusion == "success")
    | .name | capture("^Publish evals attempt (?<n>[1-9][0-9]*)$").n
  ' "$RUNNER_TEMP/evals-jobs.json") || return 1
  [[ $attempt -le $GITHUB_RUN_ATTEMPT ]] || return 1
  for path in results/evals-"$control"-attempt-*; do
    number=${path##*-}
    [[ $number =~ ^[1-9][0-9]*$ && $number -le $attempt ]] || return 1
  done
  directory="results/evals-$control-attempt-$attempt"
  [[ -d $directory ]] || return 1
  echo "Using $directory"
}

failed=0
want=
check() {
  local file="$directory/$2.json" rust=$3 names
  if ! names=$(jq -ce --arg rust "$rust" --arg sha "$GITHUB_SHA" '
    select(.commit == $sha and .status == "passed" and (.scenarios | length) > 0 and all(.scenarios[]; .status == "passed"))
    | select(([.services | to_entries[] | select(.value.impl == "rust") | .key] | sort | join(" ")) == $rust)
    | [.scenarios[].name] | sort' "$file"); then
    echo "::error::$1: $2.json is missing, has the wrong commit, did not pass or ran other services than Rust '$rust'"
    failed=1
    return
  fi
  want=${want:-$names}
  if [[ "$names" != "$want" ]]; then
    echo "::error::$1: $2.json has other scenarios than the first run"
    failed=1
  fi
  echo "- $2 in lane $1: $(jq length <<< "$names") scenarios passed, Rust: ${rust:-none}" | tee -a "$GITHUB_STEP_SUMMARY"
}
while IFS=: read -r control rust; do
  if ! select_attempt "$control"; then
    echo "::error::$control: missing, failed or inconsistent lane attempt"
    failed=1
    continue
  fi
  check "$control" baseline ""
  if [[ -n "$rust" ]]; then check "$control" "$control" "$rust"; fi
  check "$control" "worker_$control" "${rust:+$rust }worker"
done <<'LANES'
baseline:
rust_frontend:frontend
rust_history:history
rust_matching:matching
rust_frontend_history:frontend history
rust_frontend_matching:frontend matching
rust_history_matching:history matching
rust_together:frontend history matching
LANES
[[ "$LANES" == success ]] || { echo "::error::The lanes ended with $LANES"; failed=1; }
exit "$failed"
