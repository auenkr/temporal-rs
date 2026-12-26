# Run only in the disposable paired Frontend workflow. The homogeneous runs
# have already finished. Keep mixed traces outside the strict API inventory.
set -euo pipefail
source scripts/frontend-databases.sh
[[ $GITHUB_ACTIONS == true && $EVALS_SCENARIO == frontend_rejoin ]]
dir=$1
check_phase() {
  local folder=$1 log=$2
  grep -E '^(QUOTA|REJOIN) ' "$log.txt" > "$folder/phases.txt"
  awk 'NR==1 {p=$2; s=$4} NR==3 {q=$2; t=$4}
       NR<=2 && ($2!=p || $4!=s) {exit 1}
       NR>2 && ($2!=q || $4!=t) {exit 1}
       END {if (NR!=4 || p==q) exit 1}' "$folder/peer-proof.tsv"
  awk 'NR==1 {p=$2; s=$4} $2!=p || $4!=s {exit 1} END {if (NR!=2) exit 1}' "$folder/proof.tsv"
  for file in calls peer-calls; do
    grep -E '/(ScanWorkflowExecutions|RegisterNamespace|PollWorkflowTaskQueue)[[:space:]]' "$folder/$file.tsv" > "$folder/$file-rejoin.tsv"
    count=10
    if [[ $file == peer-calls ]]; then count=6; fi
    test "$(grep -c 'ResourceExhausted$' "$folder/$file-rejoin.tsv")" = "$count"
    diff -u "$dir/go/$file-rejoin.tsv" "$folder/$file-rejoin.tsv"
  done
  diff -u "$dir/go/phases.txt" "$folder/phases.txt"
}
for side in go rust; do
  check_phase "$dir/$side" "$RUNNER_TEMP/frontend_rejoin-$side"
done
for side in go rust; do
  export FRONTEND_IMPL="$side" FRONTEND_PEER_IMPL=go
  if [[ $side == go ]]; then export FRONTEND_PEER_IMPL=rust; fi
  export FRONTEND_TRACE_DIR="$RESULTS/mixed/$side"
  mkdir -p "$FRONTEND_TRACE_DIR"
  frontend_databases frontend_rejoin_mixed "$side"
  bash scripts/setup-postgres.sh "$DBNAME" "$VISIBILITY_DBNAME"
  log="$RUNNER_TEMP/frontend_rejoin_mixed-$side"
  ../bin/evals run -label "$side" -iterations 1 -out "$FRONTEND_TRACE_DIR/result.json" -logs "$log" | tee "$log.txt"
  jq -e '[.scenarios[].name]==["frontend_rejoin"]' "$FRONTEND_TRACE_DIR/result.json"
  ../bin/evals compare "$dir/go/result.json" "$FRONTEND_TRACE_DIR/result.json"
  check_phase "$FRONTEND_TRACE_DIR" "$log"
done
