# Local standalone ID reuse after operator termination

Base `34217422c` covers acknowledged cancellation. Workflow termination and
passive conflict termination do not exercise the local standalone operator
RPC, previously a Rust stub. Go's Activity.Terminate deduplicates by request
ID before checking terminal state; applyTerminated records reason and identity
without waiting for a worker acknowledgment.

Compare termination against cancellation on the same Go peers. Require old
close time and exact failure before and after replacement, termination replay
and distinct-request rejection, closed start replay, one distinct successor,
unchanged SQL on stale completion and cancellation acknowledgment, and explicit
and current run outcomes. No replication or concurrency claim.

Baseline `52223673894`, job `161495220278`, stopped on Go → Go after the
identical termination replay succeeded. A distinct request returned NotFound
with `activity not found for ID: <id>`, not the internal closed-status text.
Pinned Go `chasm/lib/activity/activity.go:502` checks the nonempty matching
request ID first; `service/history/chasm_engine.go:1652` translates NotFound
using the component display name and business ID. Keep exact code and message
checks. Rust uses the existing closed-run path after the replay check. The
baseline did not reach Rust; this correction is based on Go and source inspection.

Actions `52224304596`, paired job `161497257671`, passed at
`07c470d705a084cbdd4238e4825bf96c7e4255f7`. Both termination and acknowledged
cancellation ran on all-Go restarts and Rust → Rust, Rust → Go and Go → Rust
with Go peers. This covers explicitly addressed, started eager activities.
It does not establish paused or pending-operator transitions, omitted run IDs,
Frontend validation edge cases, or races between competing replacements.

M2: use the net Rust and eval changes from `34217422c..07c470d70` after
sequential canceled reuse. Do not take the intermediate closed-status error.
With pause support, use the shared standalone operator handler and permit
Terminate in the idle operator guard. Preserve any concurrent reuse selector.
Register `history_standalone_reuse_terminated` once in the existing matrix;
omit the temporary `history-terminated-reuse.yml` caller. No replica changes.
