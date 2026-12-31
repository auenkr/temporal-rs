#!/usr/bin/env bash
set -euo pipefail
# Check the ordering contract against the checked-out Go submodule.
awk '/func .* UpdateWorkflowExecution\(/ { active=1 }
  active && /range request.UpdateWorkflowNewEvents/ { old=NR }
  active && /range request.NewWorkflowNewEvents/ { newrun=NR }
  active && /m.AppendHistoryNodes\(ctx, req\)/ { appendAt[++n]=NR }
  active && /return m.txExecuteShardLocked/ { lock=NR; exit }
  END { exit !(old && old < appendAt[1] && appendAt[1] < newrun && newrun < appendAt[2] && appendAt[2] < lock) }' go/common/persistence/sql/execution.go
cd rust
cargo test --locked -p temporal-persistence sql::reset_signal_tests::mysql_continue_as_new_rollback -- --ignored --exact --nocapture | tee "$RUNNER_TEMP/continue.log"
grep -F 'test result: ok. 1 passed' "$RUNNER_TEMP/continue.log"
