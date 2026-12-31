# Isolated recovery of a partially dispatched cancellation page

Base 119314ff1. Run worker-query-recovery.yml manually. The separate
[stock reproduction](worker-batch-count-parity.md) still requires 11/11
and fails at 10/10 against eleven canceled histories. Neither production
service registration nor stock Worker code changes here.

The disposable Go Frontend loads an adapter on top of the pinned producer's
request barrier. It is scoped to one generated namespace, one known job ID,
its cancellation identity and the Worker's adjusted query with requested
page size 1000. The namespace visibility cap remains two. SDK snapshot
requests use page size two and see live results without the adapter.

1. Before returning a page, sync the protobuf response and an intent for
   every selected workflow/run to the runner filesystem. Each immutable
   record is linked into place and the directory synced. Page keys include
   job, query and input cursor. Intents bind a run pair to the deterministic
   request ID used by both Workers. Re-reading the same cursor restores the
   saved response including the original continuation.
2. Before forwarding a cancellation, validate the intent and request ID.
   Force a database read with History DescribeMutableState. Verify namespace,
   workflow and run, then compare CancelRequested and CancelRequestId with
   the operation. Pinned Go stores this first-writer ID in active mutable
   state, outside the public history event. A different winner or unrelated
   closure fails closed. After a new forward, require persisted ownership
   before acknowledging success. A previously verified winner needs no
   second History cancellation. Public Describe and Worker counters are
   never rewritten.
3. The checker keeps the live eligibility set separate from the replayed
   page. It verifies the exact resumed page, one recovered operation on the
   omitted run, eleven intents, three plus eight distinct forwards and a
   negative check with a different job ID against the same persisted winner.
   It also checks histories, controls, ownership, visibility and SQL. The
   negative check exercises the classifier, not a second racing client.

[First run](https://github.com/auenkr/temporal-rs/actions/runs/53052603226)
reported eleven in all arms but failed the timing assertion. The logical
cursor chain removes speculative source pages. The interrupted page had
already produced a real effect, so the physical timing bound must include
unique runs fetched by both attempts. Repeated reads add no new capacity.

## Limits

The unmodified Go Worker can take over only with the adapter and the same
page store available from the first dispatch. A stock Frontend cannot
reconstruct lost selections from a normal checkpoint. This prototype has
one local store and one stable Frontend, Go History on the active cluster,
sequential Workers and no shared polling. It does not handle existing stock
jobs, repeated job IDs, multi-host storage, retention, failover, concurrent
selection changes or a missing first-writer field. The snapshot covers
individual returned pages, not the entire query at submission time.

## Verified results

[Same-language restarts](https://github.com/auenkr/temporal-rs/actions/runs/53053684166/job/164281842970)
and [cross-language replacements](https://github.com/auenkr/temporal-rs/actions/runs/53053684166/job/164281843295)
passed at 3d92dd8ee with Go 6f1263af4e13f70502187053004d4680d582e043.

| Worker handoff | Running / visible at kill | Retry rows | Recovered | Completed / total | Errors |
| --- | --- | --- | --- | --- | --- |
| Go to Go | 2 of 11 / 3 | 9 | 1 | 11/11 | 0 |
| Rust to Rust | 2 of 11 / 3 | 9 | 1 | 11/11 | 0 |
| Go to Rust | 2 of 11 / 3 | 9 | 1 | 11/11 | 0 |
| Rust to Go | 2 of 11 / 3 | 9 | 1 | 11/11 | 0 |

Each arm held and aborted request four. Target-9 had already closed before
its page advanced the checkpoint. The live eligible set contained eight
runs. Attempt two resumed the exact cursor, saw nine saved or remaining
pairs, and recovered target-9 without forwarding a duplicate. All eleven
target histories had one request each. Both excluded controls had none.
SQL verified 14 executions, current pointers, histories and visibility
rows with eleven canceled and three completed. The stock workflow and its
checker extension are unchanged from 119314ff1.
