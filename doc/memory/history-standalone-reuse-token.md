# Local closed-run replay versus ID reuse

Independent of the queued stale backlog control. Complete an eager run and replace History. Pinned Go `handleExecutionConflict` checks the current request ID before the closed-run policy. An identical explicit ALLOW_DUPLICATE request must return the original run, not started, without another token or SQL mutation. Change only the request ID and require a distinct run and token with the same attempt stamp.

Submit the prior token with a different result while the successor runs and after it completes. Require NotFound, unchanged current pointer including xmin and all execution and node columns, explicit old and new results, and latest resolving to the successor. Local active starts only, no replica replacement.

Baseline 52129661600 at 87c5f6ff6 reached Rust restart and rejected the distinct request with Unimplemented `standalone activity ID conflict policy`. Production pick 65a0e8415 preserves request dedup first, holds the local pointer lease and uses UpdateCurrent with the closed incumbent's run ID and write version. SQL also requires Completed.

Actions 52131422674 at 95687cc23e8cc6c1041ad9218e93feb81575d327 passed both columns, artifact 17984778226. Three Go restarts and Rust restart, Rust to Go and Go to Rust passed closed replay, distinct successor, prior-token rejection while active and after completion, and the SQL and public identity checks above. This verifies sequential local reuse after successful eager completion, not queued stale pickup, concurrent starts, other policies or replication.

M2: apply production 65a0e8415ea4598a51cf008eb964ee174c84e7df once, plus token fixture 87c5f6ff6 and this final note. Keep only one WorkflowExecutionState import alongside M5's separate replica resolver. Do not also apply the equivalent swap-branch pick 3066757c4.

## Integrated verification

On `a62aae207`, Actions `52199088870` passed all three paired scenarios for
local eager reuse with stale tokens, cancellation before lost-ack pickup and
partition polling. Full CI `52199088134` passed workspace checks and default
PostgreSQL service swaps including Worker controls. Dedicated Matching and
timing jobs were skipped. `b2578d6ea` applies `65a0e8415` once. Skip the
equivalent `3066757c4`. The replica resolver remains separate. Cancellation
and successful eager reuse were separate scenarios. This run does not prove
reuse after cancellation or concurrent replacement.
