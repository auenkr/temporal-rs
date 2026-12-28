# Rejection-only contracts across History replacement

`52189582698` and `52192181418` compared owners in separate databases.
Neither repeated the six requests after replacing History on the same run.
`history_rejection_swap` on `3b2a2da54` seeds one workflow per lane and
tests Go→Go→Go versus Rust→Go→Rust. The mixed workflow originates on Rust;
the return leg is not an independent Go-origin workflow.

Require stable Go peers, changed History PID, expected executable and a
fresh direct connection per phase. Reload the original run ID. Compare the
six responses against the same exact status and nil-reply expectations at
every phase. Compare mutable state within each owner and keep the initial
SQL and queue/visibility baselines across both swaps, before calls, after
each rejection and after two seconds. Never reset the counters at takeover.
The namespace and observation limits in `history-rejection-effects.md`
apply. System cancellation has no workflow ID; it shares the namespace and
shard, not a live cancellation target. No success credit or runtime edits.

Initial run `52194430310`, job `161401449023`, artifact `18008709380`:
Go phase zero passed. After Go restart, before phase one's first rejection,
queue/visibility counts changed from `3|1` to `4|1`. The counts alone cannot
identify the write. Go `transfer_queue_active_task_executor.go` checks for a
pending unstarted workflow task before dispatch; the unpolled seed remained
eligible for transfer replay. This is not evidence of an RPC divergence.

The corrected setup first restarts the original owner with no rejection RPCs,
records source and operation and decodes Matching deliveries against the same
namespace, workflow, run and scheduled event 2. It then polls and completes
that task without commands, leaving the workflow open. Only then freeze the
comparison baseline. Neither subsequent ownership change permits any counter
adjustment. A replay in setup is diagnostic, not required for a pass.
Corrected Actions evidence pending.
