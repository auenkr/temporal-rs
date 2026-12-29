# Child completion after two parent resets

Select `child_redirect=true` alone in History direct ReapplyEvents.
Base `7ca580baa`. The production change is isolated to
`rust/crates/temporal-history/src/engine/child.rs` and applies independently
to the same file on `f1007bc50`.

The child's start event retains the original parent run. The previous Rust
RecordChildExecutionCompleted path required that run to be running. After a
reset it returned NotFound, a terminal result for the close transfer. Follow
each closed run's persisted ResetRunId, releasing its lease before loading
the next run with the same namespace, workflow ID and vector clock.
Match pinned Go `6f1263af4e13f70502187053004d4680d582e043`
`service/history/api/recordchildworkflowcompleted/api.go` at the 100-hop
limit. A completed run with no successor still returns the previous error.
The final run must pass the existing active namespace, initiation, version,
workflow and child first-run checks. No fallback by workflow ID was added.

## Evidence

[Paired job 162840070254](https://github.com/auenkr/temporal-rs/actions/runs/52622430339/job/162840070254)
at `b25d72b51` passed the service comparison on Rust and then fresh
pinned Go History using separate workflows, Go Frontend and Go Matching.
The job subsequently failed rustfmt on the limit error line wrap.
[Trace 18188231780](https://github.com/auenkr/temporal-rs/actions/runs/52622430339/artifacts/18188231780)
contains four persisted hops and two verified deliveries.

For each owner, initiate a real child with terminate parent-close policy
at event 5 and observe its start at 6. Complete the parent task at 9.
Reset twice at 9. Check both old execution records for WorkflowWasReset
and the exact successor, both forks' failure identities and schedule,
and the retained pending child ID and start event on each fork.
A wrong first-run ID sent to the original parent returns typed pending
child NotFound. Then complete the real child on its own queue. Its normal
close transfer delivers the result to the second fork at event 11.
Replay the real close to the original parent and require pending child
NotFound with unchanged current execution info, version, next event 12
and empty child map.

This covers two retained reset links. Deleted-parent recovery, cycles,
the maximum chain length, missing child starts, external signals and
a change of History owner during a chain remain outside this comparison.

[Retained verification 52624838684](https://github.com/auenkr/temporal-rs/actions/runs/52624838684/job/162848205987)
passed the artifact digest, hop and completion counts, unchanged eval
sources, byte comparison of the producer's rustfmt output with the final
Rust source and both formatter checks. No second service run.
Use the net delta from `7ca580baa` to omit temporary triggers.
