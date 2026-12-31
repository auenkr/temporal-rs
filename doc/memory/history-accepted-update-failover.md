# Accepted update failover with replication lag

Focused [Actions run 52951191883](https://github.com/auenkr/temporal-rs/actions/runs/52951191883)
at 8ec0b17f1 passed pinned Go → Go, Go → Rust, Rust → Go and Rust → Rust,
plus 27 focused Rust tests. Select `update-failover` in history-state-backfill.yml.

The shard-one relay withholds live replication. Deliver v1 events 1–2, 3,
and 4–6 to the passive History service. Its database must contain acceptance
5 and scheduled task 6 while the active already has task start 7. Promote
the passive namespace to v2 and wait for both namespace views. Directly
record task start 7 on the new owner and construct the token as Matching
does. The accepted request must never be sent again on this task.

The original owner's token completion returns FailedPrecondition and its
database still points to acceptance 5 with next event 8. The new owner
completes the update at 9 in batch 8 and closes at 10. Repeating that task
returns NotFound. Before and after replay, polling without a run ID resolves
the original run and expected result, with exactly one durable update.
The original six events survive intact and events 7–10 all carry v2.

No service divergence surfaced. This isolates History ownership and completion.
It does not exercise Matching redispatch, late conflicting branch reconciliation,
failback, or recovery when acceptance itself has not replicated.

## Failback after reverse catch-up

Select `update-failback` to hold both live shard-one streams. After the v2
close, the original database still has acceptance 5 and the losing v1
task start 7. Deliver v2 event 7 and batch 8–10 twice via ReplicateEventsV2
with the v1 prefix through 6. Both passes must reproduce the exact winning
history. Return ownership and prove a fresh local v11 write on shard one.
The demoted v2 owner must reject its token with FailedPrecondition. The
returned owner rejects its original v1 token with NotFound. Both databases
retain one completion at 9 in batch 8 and both current-run polls resolve
the same run and outcome.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52952374677)
found NotFound on both demoted Rust receivers. Pinned Go checks GetActiveNamespace
before task lookup in service/history/api/respondworkflowtaskcompleted/api.go.
58299f6b1 applies the same ownership check before Rust loads the workflow.
[Verification](https://github.com/auenkr/temporal-rs/actions/runs/52953385180)
passed all four pairings and 27 focused Rust tests. Failback before reverse
catch-up and automatic stream redelivery remain outside this comparison.

## Failback before catch-up with an atomic reverse delivery

Select `update-lagged`. [Run 52957061571](https://github.com/auenkr/temporal-rs/actions/runs/52957061571)
passed all four Go/Rust pairings at c1a0561f9. Open the real reverse Admin
stream before the v2 start. A late reader can begin beyond both tasks, as
[run 52955977820](https://github.com/auenkr/temporal-rs/actions/runs/52955977820)
demonstrated. Hold delivery until a fresh v11 write succeeds and the v2
and v1 completion tokens are rejected. The relay checks both original blobs
against v2 history, then groups them under the closing HistoryV2 task ID.
Require an ACK past that ID, identical ten-event history, one durable
completion at 9 in batch 8 and identical current-run results on both peers.
The lagged case sends the grouped history once. Duplicate reverse delivery
is covered separately by the earlier catch-up-before-failback case.

Rust permits this stream fork only for the linked start, task completion,
accepted update result and workflow close. The existing fork resolver checks
the shared prefix, lower local version and discardable suffix. Direct writes
to an active namespace remain guarded.

Delivery boundaries matter. With separate direct calls in
[run 52954743478](https://github.com/auenkr/temporal-rs/actions/runs/52954743478),
Go committed start 7 at v2, then failed that task at v11 with
FailoverCloseCommand and scheduled task 9. The v2 close did not win.
Rust rejected the active direct request. The grouped stream result does
not establish parity for separate deliveries or automatic sender batching.

## Separately delivered failback tasks

Use `update-separate` for both controls or `update-stream` for just the
real Admin stream. In [the baseline](https://github.com/auenkr/temporal-rs/actions/runs/52958434153)
all four direct cases passed their implementation-specific assertions.
Both Rust return owners stalled before the first stream ACK, while both Go
return owners acknowledged each task.

Direct ReplicateEventsV2 has no source cluster field. Rust derives its
source from the active namespace on passive receivers. On the active owner
this would identify the local cluster, so the RPC still returns Unavailable
for both batches on both replay passes. The v1 task start, failure and
reschedule remain intact. Go accepts both direct passes and replaces event
7 with the v2 start, then records failure and reschedule at v11. A caller
using direct redrive on the active owner cannot rely on Go behavior in Rust.

The stream identifies a peer. Rust now permits the verified intervening
start fork for a single accepted update immediately preceding the shared
schedule. After the start commits independently, loading the next transaction
fails it with FailoverCloseCommand at v11. Retain the v2 close as a sibling
only after checking the shared prefix, task identifiers, update pointer and
failover suffix. Direct RPC ownership restrictions are unchanged.

[Stream verification](https://github.com/auenkr/temporal-rs/actions/runs/52959940413)
at ba71b5c1c passed all four pairings and 27 focused Rust tests. The relay
requires an ACK covering start 7 before releasing the unmodified closing
task and another ACK covering that task. Both direct and stream fixtures
check acceptance 5 survives, then explicitly complete rescheduled task 9
with the same outcome and reject duplicate completion. Current-run polls
agree and each cluster stores one result. The returned owner records it
at 12 in batch 11 and the former owner at 9 in batch 8. This verifies
application-level agreement after worker completion. Forward replication
remains held, so cross-cluster history convergence and stream reconnect
replay of the sibling are outside this check.

## Reconnect and full current-history convergence

Select `update-reconnect`. After separately acknowledging the v2 start,
the relay observes the reader's ACK for the displaced close but cancels
the stream before forwarding that ACK. A replacement Admin stream must
receive the same source task ID and closing events, acknowledge beyond
that ID and leave the stored version histories unchanged.

[Baseline](https://github.com/auenkr/temporal-rs/actions/runs/52961007528)
passed reconnect in all four pairings. Both Rust passive receivers rejected
v11 event 8 because the displaced v2 suffix contained an update response.
814dc49cb permits a linked task completion, update result and workflow
close to be superseded by failure and reschedule of the same task. It checks
the stored completion pointer and requires the rebuilt shared prefix to
contain the matching update ID and acceptance event before applying failure.
The active namespace RPC restriction remains intact.

[Verification](https://github.com/auenkr/temporal-rs/actions/runs/52962047933)
passed all four Go/Rust combinations. The reverse reconnect uses the live
stream. Forward catch-up uses direct ReplicateEventsV2 on the passive peer
for v11 batches 8–9, 10 and 11–13, twice. Both passes require exact equality
with the contiguous 13-event winning history. Both databases point to one
completion at 12 in batch 11 for acceptance 5. Current-run polls agree,
stale v1 and demoted v2 completions fail, and the v11 duplicate is rejected.
Automatic forward stream scheduling was not exercised.

## Automatic forward scheduling during reverse reconnect

Select `update-forward`. The initial v1 prefix still uses the controlled
fixture through event 6. After failback the forward Admin stream is open
before releasing the delayed reverse tasks. No v11 catch-up RPC is used.
The observer requires contiguous v11 events 8–13 for the same run and an
ACK beyond the closing task. The reverse relay drops the first closing ACK
and requires the same task ID and original v2 events on a new stream.

[Baseline](https://github.com/auenkr/temporal-rs/actions/runs/52963006775)
showed both Rust passive peers stopped replaying the unacknowledged v2
completion after receiving the v11 failure and reschedule. The current
branch no longer contains that outcome. In 66f23883c the Rust sender can
read the retained sibling when the shared start, exact queued range,
pending reschedule and single accepted update match. The previous direct
active-namespace restriction is unchanged.

[Verification](https://github.com/auenkr/temporal-rs/actions/runs/52964288671)
passed four Go/Rust pairings and 27 focused Rust tests. Both Rust passive
peers saw forward event 8 before reverse replay and event 13 afterward.
All pairs rejected stale completions, matched the full 13-event history
and stored one completion at 12 in batch 11 with the same polled result.
This covers reconnect while the replacement task is scheduled. Replay
after that task has started or closed remains outside this case.

## Reverse replay after replacement start and close

Select `update-late` for both timings. The reverse relay drops the ACK for
the displaced v2 completion and admits the replacement stream only after
both databases and the forward observer reach event 10 (v11 task started)
or 13 (workflow closed). The replacement result contains `returned-v11`
so replaying the original outcome cannot satisfy the final polls.

In [the baseline](https://github.com/auenkr/temporal-rs/actions/runs/52965457987)
Go passed both timings. Rust senders ended the stream without replaying the
task. Rust receivers saw the replay from Go but did not acknowledge it.
ec86e98e1 extends the retained-branch sender check to the linked started
task and the exact winning completion pointer. Receivers require a unique
stored sibling and verify the replayed events against it before ACK.
This path performs no workflow mutation and keeps the active RPC guard.

[Actions verification](https://github.com/auenkr/temporal-rs/actions/runs/52966759934)
passed both timings in all four pairings. The task ID survived reconnect,
version histories were unchanged, stale completion was rejected again
and automatic forward delivery converged on all 13 events. Each database
held one completion at 12 in batch 11 and current-run polls returned the
v11 result. These checks cover one accepted update and a single replacement
task, with no receiver process restart.

## Restart the reverse History receiver before late replay

Select `update-cold`. After withholding the v2 completion ACK, wait for
both databases and the forward ACK through v11 event 10 or 13. Stop the
returned owner's isolated History process with SIGTERM and relaunch the
same executable against its existing database. Matching and Worker stay up.
Require the same next event ID, version histories and update pointer before
allowing the replacement reverse stream. At event 10 reopen the forward
stream and finish the task using the pre-restart start response.

In [the first run](https://github.com/auenkr/temporal-rs/actions/runs/52968059957)
Go replayed the acknowledged forward start on reconnect. The observer
now permits a single repeat only at tip 10 with the same run, task ID
and protobuf event. It forwards the duplicate to the real peer and still
requires contiguous delivery through 13.

[Verification](https://github.com/auenkr/temporal-rs/actions/runs/52969025261)
at 86edd155d passed eight cases and 27 focused Rust tests. All eight logs
show distinct receiver PIDs, and Go exercised the repeated start again.
Reverse replay preserved branch history, stale completion failed, and
both peers converged automatically on 13 events with one returned-v11
result at event 12 in batch 11. No service changes were needed. This
tests a graceful History restart, not a hard crash or sender restart.

## Abrupt receiver termination before delayed replay

Select `update-crash` for the same two durable boundaries. With the
reverse ACK withheld, wait for both databases and the forward ACK through
event 10 or 13. Kill only the isolated reverse History receiver and require
SIGKILL in its exit status before launching the same binary. Verify the
next event ID, version histories and update pointer before admitting replay.

[Actions run 52970152957](https://github.com/auenkr/temporal-rs/actions/runs/52970152957)
at 2e84c0e8f passed both timings in all four Go/Rust pairings and 27
focused Rust tests. Each log shows the killed PID, pending reverse task ID,
and replacement PID. The replacement start survived termination at 10.
Both cases rejected stale completion after replay and converged automatically
on all 13 events with one returned-v11 result at 12 in batch 11.
No service or ownership guard changes were needed. This covers process loss
after a durable write while replay is pending. It does not interrupt a
database transaction or terminate the reverse sender.
