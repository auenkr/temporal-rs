# December 29 combined History evidence

The frozen revision is `7dd31d2951043e7793bda996d8aecbf97c2b25fb`, with Go pinned at `6f1263af4e13f70502187053004d4680d582e043`. The integration starts at namespace tip `3c37378a2` on `b3834b924`. The latter descends from `829fde410`. All three strict producer refs and the supplemental ref point at this one frozen revision. The strict join used explicit IDs with discovery off. Each Evals producer ran one iteration with Rust History and pinned Go peers against all Go.

| Window | Run | Artifact | Scope |
| --- | --- | --- | --- |
| HANDOFF | [52448770005](https://github.com/auenkr/temporal-rs/actions/runs/52448770005) | 18116211087 | history_handoff, default and legacy DLQ |
| SYNC | [52448770177](https://github.com/auenkr/temporal-rs/actions/runs/52448770177) | 18115281905 | history_sync |
| PEERS | [52448770251](https://github.com/auenkr/temporal-rs/actions/runs/52448770251) | 18115517174 | all with History tracing |
| Strict join | [52452432308](https://github.com/auenkr/temporal-rs/actions/runs/52452432308) | 18116990370 | 79 pinned HistoryService methods |
| Supplemental | [52448770305](https://github.com/auenkr/temporal-rs/actions/runs/52448770305) | 18113819553 | seven isolated methods |
| Saved report audit | [52453198995](https://github.com/auenkr/temporal-rs/actions/runs/52453198995) | 18116497766 | read-only join on audit ref `814c377ff` |

Strict results are **70 paired successes, two rejection-only and seven unobserved**. The separate supplemental capture adds CompleteNexusOperation, CompleteNexusOperationChasm, ImportWorkflowExecution, ReapplyEvents, ReplicateEventsV2, ReplicateWorkflowState and StreamWorkflowReplicationMessages. It rejected the altered revision, truncated Nexus capture and wrong peer controls. The stream comparison measures replay and checkpoint delivery. The audit verified both source revisions and Go pins, computed an empty intersection between the supplemental methods and strict successes, and counted **77 distinct methods with successful paired evidence out of 79**. CancelNexusOperation and InvokeStateMachineMethod have paired rejections only. Keep the strict count at 70. CHASM service routes are outside the denominator.

Five unmatched PEERS rows remain in the saved evidence. Both affected methods also have paired successes.

- DescribeWorkflowExecution in queue_executors had two Go-only and two Rust-only Frontend Unknown responses. All four missing-execution messages contain different workflow and run IDs. Exact comparison preserves these differences.
- RespondWorkflowTaskCompleted in child_workflow had one Rust-only Frontend Unknown response with message `Workflow task not found.` The capture alone does not establish its cause or an extra completion.

## Integration boundaries

- `f9c33213e` combines routing and reverse heartbeat. Routing 52445164991 and import 52445164917 passed on `b26db56d8`. Reverse heartbeat runs 52445165237, 52445165174 and 52445165162 passed ten terminal failback cases on `ab9643be3`. Delayed failover 52445165120 passed eight.
- `0fdfc2752` integrates the guarded Worker, restore injection and opt-in read-only migration counts. It already contains grouped heartbeat logic. `8b7fd3cdf` adds the lease comparisons without a second runtime pick. Runs 52445300115 and 52445300097 passed. `e6ba53119` carries the missing codec import from `9e99000d2`. Corrected runs 52446983193 and 52446983266 passed. Earlier auto-triggered failures on `365bfca3d` are not rerun successes.
- `ae8e9ed49` preserves the original scheduler deadline. Long-outage runs 52445287196 and 52445287158 **failed six of eight deadline checks**. All eight drained in order. Five had more than 30 seconds of remaining heartbeat time plus mandatory retry. The sixth had 109 ms slack beyond nominal retry. See [scheduler details](scheduler-long-outage-phase.md). These failures remain distinct from strict History method coverage.
- `7dd31d295` includes the eight successful graceful Matching partition-three comparisons from 52445553422. The later SIGKILL branches, in-flight heartbeat and mid-task count experiments are outside this frozen revision. The namespace peer matrix on the underlying base passed all four cold swaps in 52444977205.

The combined branch has no new branch push triggers. Use the manual supplemental option on the History evidence workflow separately from the strict join. Keep producer refs separate to avoid Evals concurrency cancellation.

## CI revision

[Full CI 52448770201](https://github.com/auenkr/temporal-rs/actions/runs/52448770201) on the frozen revision failed Worker rustfmt, two redundant struct updates in namespace delivery and three unformatted Go lookup fixtures. Rust build, tests and protobuf comparison passed. Diagnostic run 52450946857 produced the Go formatting diff and exposed the standalone compilation of the cleanup fixture against an undefined Replicator.

Corrected revision `57d99bb5bb7888c1c7fd1f1b6b685ae23fa67eae` retains the runner formatting from `0ebf0f7dd`, removes the redundant initializers in `8fd954db3`, applies all three runner Go blobs and overlays the cleanup fixture into the pinned replicator package. [Check job 162258609015](https://github.com/auenkr/temporal-rs/actions/runs/52451538268/job/162258609015) passed workspace formatting, Clippy, build, Rust tests, Go vet and tests, five-row cleanup parity and protobuf comparison. The strict and supplemental observations above apply to the original frozen revision.

[Full CI 52451538268](https://github.com/auenkr/temporal-rs/actions/runs/52451538268) passed on that corrected revision. [Evals job 162265661529](https://github.com/auenkr/temporal-rs/actions/runs/52451538268/job/162265661529) passed the all-Go baseline, individual and combined Rust swaps, unported-service rejection guards, and the isolated Rust Worker against all eight Go Worker controls. [Artifact 18118864061](https://github.com/auenkr/temporal-rs/actions/runs/52451538268/artifacts/18118864061) contains the results. This general matrix does not cover the separate long-outage deadline probes.
