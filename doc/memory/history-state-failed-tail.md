# Continue-As-New snapshot chains ending in failure

Dispatch `history-state-backfill.yml` with `failed_tail=true`. The default
baseline, restart and promotion matrix is unchanged. This focused case uses
the existing direct ReplicateWorkflowState fixture, with ordinary stream
delivery blocked and transition history disabled, not the tiered sender.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 accepts closed snapshots
in `ndc/workflow_state_replicator.go`, backfills missing history and passes
the sanitized state to the transaction manager. A Continue-As-New predecessor
is not made current. A terminal failed run, unlike a failure with retry in
progress, has no successor and can own the workflow ID.

Rust previously required Completed for an unlinked chain tail. It now also
accepts Failed after a workflow-initiated Continue-As-New. The start must
still prove predecessor, first/original run IDs, initiator and attempt. The
close must agree with the workflow task, retry state and absence of a next
run. Retry-initiated failed tails remain unsupported. Linked runs still use
BypassCurrent and the terminal run uses BrandNew, never a forced replacement.

[52780371521](https://github.com/auenkr/temporal-rs/actions/runs/52780371521)
on 461b20396 passed Go but exposed a second Rust guard: the first task was
delayed by 977 ms, placing the start and schedule in separate batches.
Allow that layout for a failed workflow-initiated tail with a positive
backoff; the immediate layout and other ancestry checks remain in place.

[52782781583](https://github.com/auenkr/temporal-rs/actions/runs/52782781583)
on 58fe471b8 passed both implementations, formatting and four focused Rust
tests. Both two-run orders and all six three-run orders retained the failed
tail as sole current owner once delivered. Before its delivery no predecessor
owned the ID. All 22 runs fetched history once each. Duplicate snapshots
preserved branches and exact local histories. An older synthetic predecessor
tip returned Aborted, without another fetch or changes to the checked SQL
rows. Replaying all snapshots afterwards preserved the terminal owner.
