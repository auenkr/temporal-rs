# Local closed-run replay versus ID reuse

Independent of the queued stale backlog control. Complete an eager run and replace History. Pinned Go `handleExecutionConflict` checks the current request ID before the closed-run policy. An identical explicit ALLOW_DUPLICATE request must return the original run, not started, without another token or SQL mutation. Change only the request ID and require a distinct run and token with the same attempt stamp.

Submit the prior token with a different result while the successor runs and after it completes. Require NotFound, unchanged current pointer including xmin and all execution and node columns, explicit old and new results, and latest resolving to the successor. Local active starts only, no replica replacement.

Baseline 52129661600 at 87c5f6ff6 reached Rust restart and rejected the distinct request with Unimplemented `standalone activity ID conflict policy`. Production pick 65a0e8415 preserves request dedup first, holds the local pointer lease and uses UpdateCurrent with the closed incumbent's run ID and write version. SQL also requires Completed. Running conflicts and other reuse policies remain outside this pick. Paired verification pending.
