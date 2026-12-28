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

Targeted Actions evidence pending.
