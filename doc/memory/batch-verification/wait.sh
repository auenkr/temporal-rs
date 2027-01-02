#!/bin/bash
# wait.sh <ids-file> <limit-seconds> <head-sha>...: waits for exactly these run IDs.
# One list query per head SHA each minute, whatever the number of runs. The API limit is shared.
set -uo pipefail
ids=$(sort -u "$1"); end=$((SECONDS+$2)); shift 2; errors=0
[[ -n $ids && $# -gt 0 ]] || { echo "usage: wait.sh ids-file limit sha..." >&2; exit 2; }
declare -A done_=()
query() { local s; for s in "$@"; do gh api --paginate "repos/auenkr/temporal-rs/actions/runs?per_page=100&head_sha=$s" \
  -q '.workflow_runs[]|[.id,.status,.conclusion//"-",.run_attempt,.head_sha[0:9],.head_branch,.name]|@tsv' || return 1; done; }
while :; do
  if ! rows=$(query "$@" 2>${TMPDIR:-/tmp}/wait.err); then
    errors=$((errors+1)); echo "query failed ($errors): $(head -c 200 ${TMPDIR:-/tmp}/wait.err)" >&2
    ((errors<5)) || exit 2
    sleep 60; continue
  fi
  errors=0 left=0
  for want in $ids; do
    [[ -n ${done_[$want]:-} ]] && continue
    row=$(grep -P "^$want\t" <<<"$rows") || { left=$((left+1)); continue; }
    IFS=$'\t' read -r id status conclusion rest <<<"$row"
    [[ $status == completed ]] || { left=$((left+1)); continue; }
    done_[$id]=$conclusion; echo "$(date +%T) $id $conclusion $rest"
  done
  ((left)) || break
  ((SECONDS<end)) || { echo "limit reached, $left not finished" >&2; exit 3; }
  sleep 60
done
for c in "${done_[@]}"; do [[ $c == success ]] || { echo "some runs did not succeed" >&2; exit 1; }; done
echo "all ${#done_[@]} succeeded"
