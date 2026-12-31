# Pending workflow timer during lagged promotion

Select `timer-promotion` in history-state-backfill.yml.
[Actions run 52971623347](https://github.com/auenkr/temporal-rs/actions/runs/52971623347)
at 30036d1e8 passed Go → Go, Rust → Go, Go → Rust and Rust → Rust
plus 27 focused Rust tests. No service changes were needed.

The first v1 task starts a 20-second workflow timer at event 5 and forces
schedule 6. Poll the second task on the old owner but deliver only the
three original batches through 6 to the standby. Its database must contain
one timer linked to 5 with the original deadline. Open the reverse stream
before promotion so the reader observes the first v2 write.

After both History services observe ownership change, the former owner's
completion must return FailedPrecondition. Start 7 and complete 8 on v2
while the timer remains pending with unchanged expiry. Require one fire
at 9 at or after that expiry, linked to 5, and schedule 10. Complete the
follow-up and reject duplicate completions for both v2 tasks. The live
stream must carry events 7–13 in order and acknowledge beyond the closing
task. Require identical full histories, next event 14 and no timer rows
in either mutable state.

This isolates History by recording the promoted workflow task starts
directly. It verifies logical timer effects and automatic replication
after promotion. It does not count physical queue attempts, test Matching
redispatch on v2, or cover a timer already overdue at promotion.

## Overdue timer with the original firing withheld

Select `timer-overdue`. Let v1 fire a five-second timer and start the
resulting workflow task. Replicate only through TimerStarted at 5. The
standby must still hold the original deadline when promoted. Reject the
old task completion and require v2 to fire at 6, schedule at 7 and close
at 10. Reject duplicate completion. Require automatic convergence and a
covering ACK before replaying the three winning batches on the passive
peer. Recheck exact history and absence of pending timers after replay.

[Baseline](https://github.com/auenkr/temporal-rs/actions/runs/52973101960)
showed both Rust former owners stalled with eight local events after the
stream delivered the competing firing and schedule. 43d9e2ab3 permits
replacement of a matching timer firing followed by a scheduled and
started task. It checks the shared timer ID, start event and deadline
before applying the higher-version firing. The existing ownership,
ancestry and buffered-event checks still apply.

[Verification](https://github.com/auenkr/temporal-rs/actions/runs/52974424918)
passed all four pairings and 27 focused Rust tests. There is exactly one
logical firing in the converged ten-event history. Each owner fired on
its own branch before reconciliation. This does not establish exactly-once
worker execution or cover a completed task on the displaced branch.

## SDK workers and external effects during the overdue race

Select `timer-worker`. [Actions run 52976922316](https://github.com/auenkr/temporal-rs/actions/runs/52976922316)
at 4f8c9e69a passed all four Go/Rust History pairings and 27 focused
Rust tests. Two Go SDK workers use the public frontend and Matching.
The first worker sleeps five seconds, performs a local activity and
holds its completion RPC. Only events through TimerStarted at 5 reach
the standby before promotion. The stale SDK completion and its explicit
History retry both return FailedPrecondition.

Both clusters automatically converge on 11 events with one winning
TimerFired, one LocalActivity marker and result `v2 attempt=2`. The
external append log records three calls in order.

1. v1 attempt 1 writes before losing ownership.
2. v2 attempt 1 executes on the new branch and deliberately fails after writing.
3. v2 attempt 2 is the SDK retry after 100 ms.

Workflow replay consumes the marker without another callback. An exclusive
file create keyed by run ID and the single logical timer succeeds only
for v1 attempt 1. The first writer can therefore differ from the winning
workflow result. For real effects use an atomic idempotency key in the
destination and add ownership fencing if stale writers must be excluded.
This fixture uses shared files on the Actions runner and local activities.
It does not measure remote activity retries or process crash durability.

Use a named activity function. [The initial fixture](https://github.com/auenkr/temporal-rs/actions/runs/52975888484)
produced different compiler-generated closure names in live execution and
SDK replay, causing TMPRL1100 in every pairing.

## Effects without activity retries across demotion

Select `timer-effects`. [Actions run 52978252623](https://github.com/auenkr/temporal-rs/actions/runs/52978252623)
at 87c5a6711 passed both timings in all four History pairings and 27
focused Rust tests. Both SDK workers use maximum attempts 1.

* `timer-before` waits for the v1 effect and holds its completion RPC
  until both clusters confirm demotion.
* `timer-inflight` waits for entry into the v1 local activity, verifies
  the append log is absent after demotion, then permits the write.

In each case v1 had started its workflow task and callback before losing
ownership. Both stale completion submissions failed. A new task start
on an untouched execution on the same shard returned FailedPrecondition
on the demoted History service and left its two-event history intact.
The observed duplicate came from already-started work plus the promoted
worker's own first attempt. Each append log contained v1 attempt 1 then
v2 attempt 1. Both peers converged automatically on the same 11 events
with one timer firing, one local activity marker and result v2 attempt 1.
SDK replay made no further call.

The driver waits for the v1 worker process to exit before launching v2.
The effect fixture syncs a complete temporary file, publishes it under
the run/timer key with a no-overwrite hard link and syncs the directory.
The same inode and v1 value survive worker replacement. This demonstrates
process-independent deduplication on shared storage. It also shows why a
first-writer key alone cannot ensure that the winning owner wrote the
effect. No host failure, remote activity dispatch or downstream fencing
service was tested.
