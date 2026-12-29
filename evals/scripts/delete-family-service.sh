#!/usr/bin/env bash
set -euo pipefail
test "${GITHUB_ACTIONS:-}" = true
test "$FAMILY_TASKS" = "$RUNNER_TEMP/family-tasks"
for index in {0..26}; do
  test -s "$FAMILY_TASKS/$index.task"
  test -s "$FAMILY_TASKS/$index.reply"
done
test ! -e "$FAMILY_TASKS/27.task"
cargo test --locked -p temporal-worker --features delete-namespace-eval --lib \
  -- --ignored --exact delete_namespace::guarded::service::isolated_service_dispatch --nocapture \
  | tee "$RUNNER_TEMP/service-dispatch.log"
grep -Fq 'test result: ok. 1 passed' "$RUNNER_TEMP/service-dispatch.log"
test "$(grep -c 'workflow completions=8 mock activity replies=2' "$RUNNER_TEMP/service-dispatch.log")" = 3
