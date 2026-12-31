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
in target count and drain-bit clearance across multiple owners unverified here.
