#!/bin/bash
# wait.sh <ids-file> <limit-seconds> [interval]: waits for exactly these run IDs.
# One repository-wide list request per interval (ETag: an unchanged answer costs no quota).
set -uo pipefail
ids=$(sort -u "$1"); end=$((SECONDS+$2)); every=${3:-120}; errors=0
R=repos/auenkr/temporal-rs/actions/runs; declare -A done_=(); t=$(mktemp -d)
first=$(gh api $R/$(sort -n "$1" | head -1) -q .created_at) || exit 2
row='[.id,.status,.conclusion//"-",.run_attempt,.head_sha[0:9],.head_branch,.name]|@tsv'
etag=
while :; do
  gh api -i "$R?per_page=100&created=>=$first" ${etag:+-H "If-None-Match: $etag"} > $t/r 2>$t/err
  code=$(head -1 $t/r | grep -oE ' [0-9]{3}' | tr -d ' ')
  if [[ $code == 200 ]]; then
    errors=0; etag=$(grep -i '^etag:' $t/r | cut -d' ' -f2- | tr -d '\r')
    sed '1,/^\r*$/d' $t/r | jq -r ".workflow_runs[]|$row" > $t/rows
    # Unfinished runs beyond the first page: read more pages, not one request per run.
    for page in 2 3 4 5; do
      miss=0; for want in $ids; do [[ -n ${done_[$want]:-} ]] || grep -qP "^$want\t" $t/rows || miss=1; done
      ((miss)) || break
      gh api "$R?per_page=100&page=$page&created=>=$first" -q ".workflow_runs[]|$row" >> $t/rows || break
    done
    for want in $ids; do
      [[ -n ${done_[$want]:-} ]] && continue
      l=$(grep -m1 -P "^$want\t" $t/rows) || continue
      IFS=$'\t' read -r id status conclusion rest <<<"$l"
      [[ $status == completed ]] || continue
      done_[$id]=$conclusion; echo "$(date +%T) $id $conclusion $rest"
    done
  elif [[ $code != 304 ]]; then
    errors=$((errors+1)); echo "query failed ($errors): ${code:-no answer} $(head -c 150 $t/err)" >&2; ((errors<5)) || exit 2
  fi
  n=$(wc -w <<<"$ids"); ((${#done_[@]}>=n)) && break
  ((SECONDS<end)) || { echo "limit reached, $((n-${#done_[@]})) not finished" >&2; exit 3; }
  sleep $every
done
for c in "${done_[@]}"; do [[ $c == success ]] || { echo "some runs did not succeed" >&2; exit 1; }; done
echo "all ${#done_[@]} succeeded"
