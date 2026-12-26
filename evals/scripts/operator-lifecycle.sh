#!/usr/bin/env bash
set -euo pipefail
impl=${1:?expected go or rust}
[[ "$GITHUB_ACTIONS" == true && ( "$impl" == go || "$impl" == rust ) ]]
export HISTORY_IMPL=go MATCHING_IMPL=go WORKER_IMPL=go FRONTEND_IMPL=$impl EVALS_SCENARIO=operator_lifecycle
export DBNAME=operator_$impl VISIBILITY_DBNAME=operator_${impl}_visibility
../bin/evals run -label "operator_$impl" -iterations 1 -out "$RESULTS/$impl.json" -logs "$RESULTS/$impl-logs"
