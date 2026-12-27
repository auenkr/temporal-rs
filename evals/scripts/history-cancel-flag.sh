#!/usr/bin/env bash
set -euo pipefail
[[ $GITHUB_ACTIONS == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 ]]
[[ $1 == go || $1 == rust ]]
export HISTORY_IMPL="$1" DBNAME="cancel_flag_$1" VISIBILITY_DBNAME="cancel_flag_visibility_$1"
bash scripts/setup-postgres.sh "$DBNAME" "$VISIBILITY_DBNAME"
../bin/cancel.test -test.v -test.timeout=6m -test.run='^TestCancelTaskPersistence$' | tee "../results/$1.trace"
grep -F -- '--- PASS: TestCancelTaskPersistence (' "../results/$1.trace"
sed -n "s/^.*history=$1 namespace=/namespace=/p" "../results/$1.trace" | sort > "../results/$1.counts"
test "$(wc -l < "../results/$1.counts")" -eq 4
