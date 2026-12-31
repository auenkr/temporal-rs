#!/usr/bin/env bash
set -euo pipefail
repo=$PWD
cd rust
cargo test --locked -p temporal-persistence sql::reset_signal_tests::mysql_continue_as_new_rollback -- --ignored --exact --nocapture | tee "$RUNNER_TEMP/continue.log"
grep -F 'test result: ok. 1 passed' "$RUNNER_TEMP/continue.log"
cd "$repo/go"
go test -count=1 -v -timeout 10m "$repo/evals/history/testdata/mysql-continue/continue_test.go" | tee "$RUNNER_TEMP/continue-go.log"
grep -F -- '--- PASS: TestMySQLContinue ' "$RUNNER_TEMP/continue-go.log"
