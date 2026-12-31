#!/usr/bin/env bash
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true ]]
case ${RESET_FENCE_STORE:-} in
  mysql8)
    rust_test=mysql_continue_as_new_rollback
    go_test=TestMySQLContinue
    ready=31.ready
    ;;
  postgres12)
    rust_test=postgres_creation_conflicts
    go_test=TestPostgresCreationConflicts
    ready=postgres.ready
    ;;
  *) exit 1 ;;
esac
if [[ ${STALE_WRITES:-false} == true ]]; then
  rust_test=sql_stale_writes
  go_test=TestSQLStaleWrites
  ready=stale.ready
fi
if [[ ${SQL_ROLLBACK:-false} == true ]]; then
  rust_test=sql_conflict_rollback
  go_test=TestSQLRollback
  ready=rollback.ready
fi
repo=$PWD
export CONTINUE_GATE
CONTINUE_GATE=$(mktemp -d)
trap 'rm -rf "$CONTINUE_GATE"' EXIT
cd "$repo/go"
go test -c -o "$CONTINUE_GATE/compare" "$repo"/evals/history/testdata/mysql-continue/*_test.go
cd "$repo/rust"
cargo test --locked -p temporal-persistence "sql::reset_signal_tests::$rust_test" -- --ignored --exact --nocapture >"$RUNNER_TEMP/continue.log" 2>&1 &
writer=$!
trap 'kill "$writer" 2>/dev/null || true; cat "$RUNNER_TEMP/continue.log"; rm -rf "$CONTINUE_GATE"' EXIT
until [[ -f "$CONTINUE_GATE/$ready" ]]; do
  kill -0 "$writer" || exit 1
  sleep 0.2
done
"$CONTINUE_GATE/compare" -test.run "^$go_test$" -test.v -test.timeout=5m | tee "$RUNNER_TEMP/continue-go.log"
wait "$writer"
grep -F 'test result: ok. 1 passed' "$RUNNER_TEMP/continue.log"
grep -F -- "--- PASS: $go_test " "$RUNNER_TEMP/continue-go.log"
if [[ ${SQL_ROLLBACK:-false} == true && $RESET_FENCE_STORE == postgres12 ]]; then
  cargo test --locked -p temporal-history --lib sql_record_version_boundary | tee "$RUNNER_TEMP/version.log"
  grep -F 'test result: ok. 1 passed' "$RUNNER_TEMP/version.log"
fi
