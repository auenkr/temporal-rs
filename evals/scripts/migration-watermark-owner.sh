#!/usr/bin/env bash
# In the scoped global Worker Actions build, with the SDK namespace overlay.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${SQL_HOST:-} == 127.0.0.1 && ${SQL_PORT:-} == 5432 ]]
root=${RESULTS:?}
export LEGACY_DLQ_CONFIG="$RUNNER_TEMP/local-watermark.yaml" EVALS_SCENARIO=history_handoff
sed 's/enableGlobalNamespace: false/enableGlobalNamespace: true/' ../rust/crates/temporal-config/src/config_template_embedded.yaml > "$LEGACY_DLQ_CONFIG"
grep -q 'enableGlobalNamespace: true' "$LEGACY_DLQ_CONFIG"
for kind in go rust; do
    export HISTORY_KIND="$kind" RESULTS="$root/$kind"
    export DBNAME="temporal_wm_owner_$kind" VISIBILITY_DBNAME="temporal_visibility_wm_owner_$kind"
    mkdir "$RESULTS"
    scripts/setup-postgres.sh "$DBNAME" "$VISIBILITY_DBNAME"
    ../bin/live.test -test.v -test.timeout=7m -test.run '^TestMigrationWatermarkOwners$' 2>&1 | tee "$RESULTS/live.log"
    grep -F -- '--- PASS: TestMigrationWatermarkOwners' "$RESULTS/live.log"
    if [[ ${EVALS_WATERMARK_HANDOFF:-} == 1 ]]; then
        test "$(grep -c 'watermark replay=' "$RESULTS/live.log")" = 32
        test "$(grep -c 'watermark interrupted=' "$RESULTS/live.log")" = 2
    else
        test "$(grep -c 'watermark phase=' "$RESULTS/live.log")" = 12
    fi
done
