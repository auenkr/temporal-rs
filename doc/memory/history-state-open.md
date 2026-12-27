# Open incoming workflow snapshots

Actions 52094369946 at `eb03c8e38808cb042314129fe19905e88ce8d0a2`
passed `state_backfill` with pinned Go `6f1263af4e13f70502187053004d4680d582e043`
(161080353986) and only standby History replaced by Rust (161080353739).
The three malformed snapshot unit checks also passed.

Go's `ndc/workflow_state_replicator.go` rejects non-completed state before
the force path. Both receivers returned Internal with exactly
`Replicate non completed workflow state is not supported.` for ordinary
and forced `ReplicateWorkflowState`. No runtime change is needed. This is
not a ban on replicating live workflows: `ReplicateEventsV2` accepted the
real start and scheduled-task batch used to seed the positive control.

Each job used two live Go runs (scheduled event 2, not started, next 3).
One standby run and owner stayed NotFound; the seeded owner retained its
pending task. Across all four calls and their repeats after cold Go takeover,
no raw history fetch occurred and PostgreSQL execution, current, tree and
node row identities (`xmin`, `ctid`) remained unchanged or absent. These
are short-lived fixture checks, not portable storage identifiers. Coverage
does not include started tasks, transition-based sync or other databases.

## Started tasks and original tokens

Actions 52095763231 tested `95a555feebba6499e80aa146e03ddf59f10dfb73`
on `t3/history-state-inflight`: Go 161084846657 and Rust standby History
161084846312 both passed `state_backfill`. No runtime delta was needed.
Each job checked 24 exact rejections: pending, workflow task started at
event 3, or activity scheduled at 5 with persisted start time and nonzero
started ID; absent or seeded standby; ordinary or forced; before and after
cold Go takeover. The seeded standby intentionally only has events 1–2.
Neither newer live snapshot advanced it. The same SQL row and raw-read
guards held and the source database mutable state stayed protobuf-equal.

After takeover each job used the original two workflow and two activity
tokens on the still-active Go source. Local history confirmed both
WorkflowExecutionCompleted and both ActivityTaskCompleted events. This
tests source token survival, not token transfer to another cluster, source
restart, task expiry, heartbeat retries or namespace promotion.
