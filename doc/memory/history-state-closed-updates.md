# Closed workflow update recovery

Dispatch `history-state-backfill.yml` with `cancellation=update-closed`.
The active History service admits an update before the first worker poll.
Task completion 4, update acceptance 5, update completion 6 and workflow
completion 7 share a batch. The update can succeed or return an application
failure while the workflow itself completes successfully.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` keys acceptance by
protocol instance ID and replaces it with a completion pointer at event 6,
batch 4. The count stays one. The outcome lives in history, not in that
pointer. Validate the request and result IDs, sequencing and acceptance
links, rebuild the map before publication, and compare it on replay.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52921459077)
found that both Go receivers could poll after replication while Rust
returned namespace-not-active despite storing the correct pointer. Go's
`service/history/api/pollupdate/api.go` obtains a read lease. Rust now uses
the same local read path as DescribeMutableState for polling. Update
admission still requires the active namespace.

[Focused run 52922321786](https://github.com/auenkr/temporal-rs/actions/runs/52922321786)
at `29a6591a9` passed 27 Rust tests and all eight Go/Rust comparisons.
Two snapshot deliveries retained current ownership, exact history, branch,
pointer and outcome with one successful fetch. Unknown IDs returned
NotFound. Rust rejected corrupt counts, keys and pointers before publication,
changed pointers on replay, and standby update writes.

## Remaining recovery priorities

1. Split acceptance and completion across tasks. The completion batch is
   then different from the acceptance batch. Also test an accepted update
   interrupted by closure; do not manufacture a completion pointer.
2. Multiple updates and linked runs. Test mixed outcomes, swapped pointers,
   reused IDs and stale predecessors without changing the current owner.
3. Reset admissions, callbacks and Nexus context. Go can omit the accepted
   request after an admission event. Require that durable evidence before
   accepting a missing request or restoring callback state.
4. Other guarded snapshot families include pending external cancellation
   requests, multiple or nested children and mixed pending work with updates.
   Keep buffered events, forks and transition-based recovery separate from
   this standalone single-branch case.
