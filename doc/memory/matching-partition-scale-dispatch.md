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
