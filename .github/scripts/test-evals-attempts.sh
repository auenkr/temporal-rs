#!/usr/bin/env bash
# Run on a disposable Actions fixture with a retried baseline and seven carried lanes.
set -euo pipefail
verify=$(dirname "$0")/verify-evals.sh
export LANES=success GITHUB_STEP_SUMMARY=/dev/null
old=results/evals-baseline-attempt-1
new=results/evals-baseline-attempt-2
jobs=$RUNNER_TEMP/evals-jobs.json
reject() {
  if bash "$verify" > "$RUNNER_TEMP/rejection" 2>&1; then
    echo "Unexpected success: $1"
    exit 1
  fi
  grep -q '^::error::' "$RUNNER_TEMP/rejection"
  echo "Rejected $1"
}
bash "$verify"
# A green old artifact must never cover a bad, incomplete or missing retry.
cp "$new/worker_baseline.json" "$old/"
mv "$new" "$RUNNER_TEMP/retry"
reject missing-artifact
mv "$RUNNER_TEMP/retry" "$new"
rm "$new/worker_baseline.json"
reject missing-file
for expr in '.status="failed"' '.scenarios[0].status="failed"' '.scenarios=[]' '.scenarios[0].name="different"' '.services.worker.impl="go"' '.commit="stale"'; do
  jq "$expr" "$old/worker_baseline.json" > "$new/worker_baseline.json"
  reject "$expr"
done
cp "$old/worker_baseline.json" "$new/"
cp "$jobs" "$RUNNER_TEMP/original"
jq '(.[] | .jobs[] | select(.name=="baseline") | .conclusion)="failure"' "$RUNNER_TEMP/original" > "$jobs"
reject failed-job
cp "$RUNNER_TEMP/original" "$jobs"
LANES=failure reject failed-matrix
# Numeric ordering must treat attempt 10 as newer than attempt 2.
export GITHUB_RUN_ATTEMPT=10
cp -r "$new" results/evals-baseline-attempt-10
sed -i 's/passed/failed/g' "$new/worker_baseline.json"
sed -i 's/Publish evals attempt 2/Publish evals attempt 10/g' "$jobs"
bash "$verify"
echo "Verified numeric attempt 10"
