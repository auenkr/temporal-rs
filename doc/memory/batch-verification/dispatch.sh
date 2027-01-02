#!/bin/bash
# dispatch.sh <candidate-sha> <list-file> <ids-file>
# List lines are "ref workflow [-f key=value ...]". Each ref must point at the candidate.
set -uo pipefail
sha=$1 list=$2 out=$3 R=auenkr/temporal-rs start=$(date -u +%FT%TZ)
one() { read -r ref wf args <<<"$1"; gh workflow run "$wf.yml" -R auenkr/temporal-rs --ref "$ref" $args >/dev/null 2>&1 && echo "ok $1" || echo "FAILED $1"; }
export -f one
grep -v '^$' "$list" | tr '\n' '\0' | xargs -0 -P6 -I{} bash -c 'one "$1"' _ {} 
want=$(grep -vc '^$' "$list")
for _ in 1 2 3 4 5 6 7 8; do
  sleep 6
  gh api --paginate "repos/$R/actions/runs?per_page=100&event=workflow_dispatch&head_sha=$sha&created=>=$start" \
    -q '.workflow_runs[]|[.id,.name,.head_branch]|@tsv' > "$out.tsv" || { echo "query failed" >&2; continue; }
  [[ $(wc -l < "$out.tsv") -ge $want ]] && break
done
cut -f1 "$out.tsv" > "$out"; echo "wanted $want, listed $(wc -l < "$out")"; cat "$out.tsv"
