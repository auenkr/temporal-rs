#!/bin/bash
# verify.sh <ids-file> <outdir> <sha>: saves jobs, logs and artifact digests, and checks them.
set -uo pipefail
ids=$1 o=$2 export_sha=$3; A=repos/auenkr/temporal-rs/actions; export A o; mkdir -p $o/log $o/jobs $o/art
xargs -P8 -I{} sh -c 'gh api --paginate "$A/runs/{}/jobs?per_page=100" -q ".jobs[]|[.run_id,.id,.conclusion,.run_attempt,.name]|@tsv" > $o/jobs/{}' < $ids
cat $o/jobs/* > $o/jobs.tsv
awk -F'\t' '$3!="skipped"{print $2}' $o/jobs.tsv | xargs -P8 -I{} sh -c '[ -s $o/log/{} ] || gh api $A/jobs/{}/logs > $o/log/{} || echo "log query failed {}"'
xargs -P8 -I{} sh -c 'gh api --paginate "$A/runs/{}/artifacts?per_page=100" -q ".artifacts[]|[.workflow_run.id,.id,.expired,.digest,.size_in_bytes,.name]|@tsv" > $o/art/{}' < $ids
cat $o/art/* > $o/artifacts.tsv
echo "jobs by conclusion:"; cut -f3 $o/jobs.tsv | sort | uniq -c
echo "logs without the SHA:"; for f in $(grep -L $export_sha $o/log/*); do grep -P "\t$(basename $f)\t" $o/jobs.tsv; done
echo "suspicious lines:"; grep -cE '##\[error\]|panicked at|test result: FAILED|^[^ ]+ --- FAIL' $o/log/* | grep -v ':0$'
echo "artifacts: $(wc -l < $o/artifacts.tsv), bytes $(awk -F'\t' '{s+=$5}END{print s}' $o/artifacts.tsv)"
