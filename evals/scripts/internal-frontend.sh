#!/usr/bin/env bash
set -euo pipefail
impl=${1:?expected go or rust}
[[ "$GITHUB_ACTIONS" == true && ( "$impl" == go || "$impl" == rust ) ]]
export HISTORY_IMPL=go MATCHING_IMPL=go WORKER_IMPL=go
DBNAME=external_$impl VISIBILITY_DBNAME=external_${impl}_visibility FRONTEND_IMPL=$impl EVALS_SCENARIO=workflow_activity \
  ../bin/evals run -label "external_$impl" -iterations 1 -out "$RESULTS/external_$impl.json" -logs "$RESULTS/external_$impl-logs"
DBNAME=internal_$impl VISIBILITY_DBNAME=internal_${impl}_visibility FRONTEND_IMPL=go INTERNAL_FRONTEND_IMPL=$impl EVALS_SCENARIO=internal_frontend \
  go test -count=1 -timeout 15m -v -run '^TestInternalFrontend$' ./cmd/evals | tee "$RESULTS/internal_$impl.log"
