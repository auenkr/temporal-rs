#!/usr/bin/env bash
# Run from evals/ in the disposable planned-transition Actions job after build.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${SQL_HOST:-} == 127.0.0.1 && ${SQL_PORT:-} == 5432 ]]
root=${RESULTS:?}
export TRANSITION_SCOPE=heartbeat-history-combined PLANNED_PAIRED_CLEANUP=true
failed=0
for arm in control rust_go control_repeat go_go; do
    export PLANNED_CONTROL=false PLANNED_REPEAT=false
    export PLANNED_HISTORY=${arm%%_*} GLOBAL_KIND=${arm##*_} RESULTS="$root/$arm"
    if [[ $arm == control* ]]; then
        export PLANNED_CONTROL=true PLANNED_HISTORY=go GLOBAL_KIND=go
    fi
    if [[ $arm == control_repeat ]]; then
        export PLANNED_REPEAT=true
    fi
    export DBNAME="temporal_planned_$arm" VISIBILITY_DBNAME="temporal_visibility_planned_$arm"
    mkdir "$RESULTS"
    scripts/setup-postgres.sh "$DBNAME" "$VISIBILITY_DBNAME"
    # Collect every arm even when an earlier deadline assertion failed.
    ../bin/planned.test -test.v -test.timeout=9m -test.run '^TestPlannedTransition$' 2>&1 | tee "$RESULTS/live.log" || failed=1
    [[ $(grep -c 'START run=' "$RESULTS/live.log") == 4 ]] || failed=1
    [[ $(grep -c "cleanup stage=advanced" "$RESULTS/live.log") == 2 ]] || failed=1
    [[ $(wc -l < "$RESULTS/trace") == 8 ]] || failed=1
done
for arm in rust_go control_repeat go_go; do
    diff -u "$root/control/trace" "$root/$arm/trace" || failed=1
done
exit "$failed"
