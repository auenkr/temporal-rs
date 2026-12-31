# Matching partition scale and dispatch backlog

Focused [Actions run 52985499464](https://github.com/auenkr/temporal-rs/actions/runs/52985499464)
on ea9d49cdc passed with pinned Go 6f1263af4 and with only Matching swapped to Rust.
Use matching_dispatch with raw mode unset. Only its fairness fixture enables the scale
manager with a one-second background interval, fixed target 1 and backlog cap 128.

Go service/matching/scale_manager.go samples loaded partitions asynchronously.
Wait for both DescribeTaskQueuePartition statistics and ScaleInfo after SQL prefill
and after drain. Go common/number/compact8.go encodes 72 as 2 and 128 as 4.
The drained partition retains a single zero byte. An empty vector would miss that
distinction. Both services returned these values in pcnt-bin on an Aborted poll
with StalePartitionCountsFailure when the client claimed 100 read/write partitions.

Both weighted and per-key queues delivered all 72 distinct first attempts per
implementation and reached zero backlog. The existing rate and fairness checks
passed. No production divergence surfaced in this path. This leaves live changes
in target count and drain-bit clearance across multiple owners to the next fixture.

## Four partitions across two hosts

Run Evals with scenario `matching_hosts`, `matching_scale_down=true`, one iteration,
and default service selection. [Run 52988807818](https://github.com/auenkr/temporal-rs/actions/runs/52988807818)
on 2bf6297e6 passed Go/Go, Rust/Rust, Go/Rust and Rust/Go in root/child 1 order.
This opt-in fixture keeps both members alive. The ordinary crash and rejoin
scenario and the raw dispatch comparison remain separate.

Pinned Go scale_manager.go marks every legacy write partition as potentially
backlogged when managed scaling first takes over. The test starts with four,
sets a fixed target of one and allows writes to shrink immediately. An eight-second
background interval and a large batch threshold leave time for initial dispatch.
All four partitions held work. The 48 persisted identities and their serialized
rows remained unchanged through another scan with four readers and one writer.
The child rejected the stale poll with Aborted, StalePartitionCountsFailure,
`counts are too far off` and 4/1 in pcnt-bin.

After delivery all owners agreed on 1/1, zero backlog and drained readers. The
child then returned `partition is invalid` and 1/1 with the same error type.
Go can retain four zero backlog bytes at this point, so use the read count for
routing. All 12 new workflows accumulated on the root and drained to zero.
Each of the 60 histories per combination had one workflow task scheduled,
started and completed with the expected result. No service change was needed.
This covers managed takeover from static counts with stable membership.
Changing a running scaler's target during a host failure is still untested.

## Child owner loss while draining

Select `matching_hosts` with `matching_scale_crash=true`, one iteration and
default implementations. This selects the managed drain fixture and kills
the peer after both owners report 4/1 with 48 tasks, before reader retirement.
The root survives. CrashCanaryService verifies SIGKILL from the child wait status.
The direct child poll gets Unavailable. Frontend, History and the remaining
Matching resolver must converge to one host. After another scan the child still
reports 4/1 to a stale poll and all 48 SQL rows must be byte-identical.
The same poller ID retries on the survivor and completes one first attempt.
Recovered partitions can start with low estimates, so the SQL comparison
is important before delivery. Final drain still requires zero stats, drained
readers and agreement on 1/1. Retired child polls must report invalid partition.

[Initial run 52992170064](https://github.com/auenkr/temporal-rs/actions/runs/52992170064)
passed Go/Go and recovered the 48 original tasks on Rust/Rust. One of the
12 fresh SDK workflows on Rust/Rust timed out after start 3, scheduled
attempt two at event 5 and completed once at event 7. Matching logged
TaskAlreadyStarted during this window. The logs do not establish where the
first response went. This remains an intermittent observation. Keep the
single-schedule assertion and capture poll receipts if it recurs.

[Expanded run 52995676445](https://github.com/auenkr/temporal-rs/actions/runs/52995676445)
on e0fbedc14 passed Go/Go, Rust/Rust, Go/Rust and Rust/Go against pinned
Go 6f1263af4. All four passed the original checks plus 12 sequential public
polls after the 12 fresh concurrent SDK workflows. Each of the 288 workflows
had one schedule, start and completion with the expected result. No runtime
change was justified. The failed endpoint probe is issued after process exit,
so it covers a transport retry before receipt, not an in-flight response loss.

## Separating poll retries from a fresh workflow timeout

In run 52992170064 Rust/Rust the SIGKILL was at 15:56:24.997 UTC. The same
poll ID succeeded on the survivor at 15:56:40.345. The 48 original results
were delivered by 15:56:41.111. The owners reported 1/1 and zero backlog
at 15:56:41.298, then 12 new tasks at 15:56:41.460. The timeout was in this
fresh batch. History showed scheduled 2, started 3, timed out 4, scheduled
5, started 6 and completed 7. The failed endpoint probe had already ended.
The contemporaneous TaskAlreadyStarted log does not identify which poll
received the first response. The original run lacked SDK receipt capture.

[Receipt comparison 53009012722](https://github.com/auenkr/temporal-rs/actions/runs/53009012722)
on 75c1aa51c used matching_hosts with matching_scale_crash enabled, one
iteration, pinned Go 6f1263af4 and the same four primary/peer combinations.
The crash-only SDK interceptor records successful nonempty workflow poll
responses by run ID and started event ID. The logs use opaque run and worker
keys. Each pairing recovered the original 48 workflows, then ran eight
batches of 12 fresh SDK workflows and 12 sequential public polls. All 384
fresh SDK histories had exactly one schedule, start and completion, with
one receipt of event 3 each. No Matching log in the uploaded artifact
reported TaskAlreadyStarted.

Only the separate control in each pairing timed out. It received event 3,
deliberately withheld completion and received event 6 on the next schedule.
That reproduces the event sequence even when both responses arrive. It
does not establish that the original response arrived. A future failure
with only receipt 6 would instead localize the missing first response to
before the SDK interceptor. Keep the strict first-attempt checks. The
original incident remains unresolved and no production change was made.

## Timeout reproduced after overlapping recovery

[Run 53012610144](https://github.com/auenkr/temporal-rs/actions/runs/53012610144)
on 7c8deb6a8 kept the default forwarding settings. The crash fixture now
holds one recovered SDK completion while submitting 12 additional workflows.
It joins poll and completion RPCs using a task-token digest in memory. For
each first delivery it checks poll invocation, History start, receipt,
completion submission, History completion and acknowledgement in order on
the same runner. The survivor retry is a direct Matching poll. The remaining
receipts come from the SDK's public WorkflowService transport.

Go/Go, Rust/Rust and Go/Rust passed. Rust primary with a killed Go peer
passed the original 48, all 12 overlapping workflows and the first fresh
wave. The held run b142a4fcd40deef6 started at 18:12:16.868 UTC, reached
the SDK at 16.875, submitted at 17.004, completed at 17.005 and was
acknowledged at 17.015. The first overlapping workflow had already
completed at 16.980. All 240 recovery timelines passed across the four arms.

The second fresh batch failed on 9852a2e0dbcc5622. History started event 3,
timed it out at 4 and scheduled attempt two at 5. Only event 6 reached the
SDK at 18:12:28.517. Its completion RPC succeeded at 28.521. No event 3
receipt or completion RPC was observed. This distinguishes the failure
from the earlier dead-endpoint retry and the deliberate unanswered poll,
which has receipts for both 3 and 6. The Rust survivor logged
TaskAlreadyStarted at 18:12:18.511. The preceding wave had seven sticky
receipts, then the failing wave had only normal receipts. The logs cannot
identify the exact hop where the first response was lost.

Commit 6f07a1af7 also logs individual History and poll timestamps before
assertions so a failing batch retains them. [Control 53015926724](https://github.com/auenkr/temporal-rs/actions/runs/53015926724)
at 5a116cff6 differs from that commit only by disabling
`matching.priorityBacklogForwarding` on the separate control branch.
All four pairings passed with 624 ordered timelines, no sticky receipts
and only deliberate control timeouts. One passing control cannot establish
causality. Both Go pri_matcher.go and Rust matcher.rs cancel priority
forwarders when the advertised backlog disappears. Capture in-flight
forwarder cancellation and target History RPC outcomes together before
attributing this to that race. The default fixture still fails on a
missing first receipt. No runtime or production configuration was changed.
