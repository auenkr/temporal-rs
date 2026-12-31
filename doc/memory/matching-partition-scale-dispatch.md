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
