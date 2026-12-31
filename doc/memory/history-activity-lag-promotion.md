# Heartbeating workflow activity during lagged promotion

See the [multi-cluster History migration checklist](history-multi-cluster-checklist.md)
for rollout priorities, production dependencies and related evidence.

Select `activity-lag` in history-state-backfill.yml.
[Actions run 52979871911](https://github.com/auenkr/temporal-rs/actions/runs/52979871911)
at e2bd06bb4 passed all four Go/Rust History pairings and 27 focused
Rust tests. No service changes were needed.

Use a workflow activity with a 20-second heartbeat timeout, a one-minute
start-to-close timeout and two attempts. Stop the live forward stream
after its ACK covers checkpoint 1. The original poller writes an effect
and records checkpoint 2. Before promotion require the same started
attempt on both peers, checkpoint 2 on the old owner and 1 on the standby.

* Before the replicated heartbeat deadline the demoted History service
  rejects the original token's heartbeat and completion with FailedPrecondition.
  Its persisted activity info remains unchanged.
* After heartbeat timeout, Matching delivers attempt 2 with checkpoint 1.
  The timeout cause is Heartbeat. The promoted owner rejects both writes
  from the old token with NotFound and preserves the replacement's state.
* Attempt 2 persists checkpoint 3 and completes once. Duplicate completion
  returns NotFound. Automatic reverse replication converges through event
  11 with one recorded activity start and completion and no pending rows.

The two poll handlers append separate synced writes. A shared run key
published by atomic hard link retains only the original value. The fixture
has one activity per run. A heartbeat acknowledged locally can be newer
than the checkpoint recovered on promotion. Work after the last replicated
checkpoint can therefore repeat. This test uses explicit poll and History
RPCs and a shared filesystem. It does not replay the withheld checkpoint
later or simulate host failure.

## Delayed checkpoint after replacement progress

Select `activity-delayed`. Keep the forward Admin stream open after its
ACK covers checkpoint 1. Hold the original SyncActivity frame for checkpoint
2 and its watermark. Verify the run, scheduled event 5, started attempt 1,
version 1 and exact source database heartbeat time before promotion. The
source has acknowledged checkpoint 2 locally while the standby still has 1.

After timeout, attempt 2 resumes from 1 and persists checkpoint 3. Release
the original frame, require a covering ACK, then retry the old heartbeat
and completion token. Both return NotFound on the new owner. The complete
persisted ActivityInfo remains equal to the checkpoint 3 snapshot.

[Run 52982333056](https://github.com/auenkr/temporal-rs/actions/runs/52982333056)
at edba46b69 passed all four Go/Rust combinations with a 12-second heartbeat
timeout. All acknowledged task 1048617 at 1048618 or higher, converged on
11 events and preserved one keyed effect across two attempts. No production
change was needed. In [the initial 20-second comparison](https://github.com/auenkr/temporal-rs/actions/runs/52981187202)
Go → Rust ended with EOF before a covering ACK was observed.

## Idle receiver status during delayed delivery

Pinned Go stream_receiver.go sends status every second by default. In
stream_sender.go and stream.go the first inbound status starts a 10-second
liveness window (sync interval × 10). One buffered signal can renew that
window once. Holding a response and all later watermarks for roughly 14
seconds can therefore succeed even when a 22-second hold loses the stream.
Rust previously sent status only on batch receipt in this path. The original
run did not retain a sender shutdown warning, so the precise EOF trigger
is inferred from the timing and code.

Rust now repeats its last successfully sent committed status while waiting
for another batch, using ReplicationStreamSyncStatusDuration and checking
shard validity. No initial status is invented. This covers idle reads only,
without changing in-flight apply or reconnect behavior.

[Focused activity-lifecycle run 52984827294](https://github.com/auenkr/temporal-rs/actions/runs/52984827294)
at 156a27677 passed 27 History tests and Go → Go and Go → Rust with both
12- and 20-second heartbeat timeouts. All streams had the scenario's
10-minute upstream deadline and no downstream deadline. Both long cases
still reported 1048616 at seconds 20 and 21 while holding 1048617. After
release Rust acknowledged 1048618 and Go 1048621. Both preserved checkpoint
3, rejected stale tokens and converged with one keyed effect. The relay
requires repeated status during the long hold and a separate covering ACK.

## Blocked SyncActivity and reconnect

The activity-blocked case forwards checkpoint 2 into History. A standby
PostgreSQL trigger sleeps on the first write to this workflow's activity 5
and raises an exception if the write survives disconnect. A sequence survives
rollback so subsequent writes can succeed. Check pg_stat_activity for PgSleep
before and after the status sample, then disconnect while still blocked.
The new relay round uses the real Go sender and requires the identical
source task ID, a covering ACK and the original heartbeat timestamp and
details on the standby before promotion.

[Run 52986233393](https://github.com/auenkr/temporal-rs/actions/runs/52986233393)
at 20a79af5d passed both pairings and 27 focused History tests. During the
write Rust repeated committed watermark 1048616 twice and Go sent 1048617
twice. This is the inclusive low watermark, so neither covers task 1048617.
Both replayed that task after reconnect and acknowledged 1048618. Attempt 2
resumed from checkpoint 2, stale tokens were rejected, and both histories
converged on 11 events with two worker calls and one keyed effect.
The Rust status loop added here covers SyncActivity persistence waits only.
It keeps the apply future pinned and checks shard validity before repeating
the previous committed request. A first batch without prior committed status
cannot emit this repeat.

## Blocked workflow history persistence

At 7dc96fe91 the same pinned apply loop covers History and SyncActivity.
The history-blocked comparison gates the standby history_node insert for
node 4 of the run, containing workflow task completion and activity schedule.
The relay observes two non-covering statuses while PostgreSQL is sleeping,
then cuts the stream. A fresh stream must replay the same schedule task and
cover it. Compare all five history events and count exactly one durable node
before polling the activity.

[Run 52987688180](https://github.com/auenkr/temporal-rs/actions/runs/52987688180)
passed both receiver comparisons and 27 focused History tests. Go reported
1048609 and Rust repeated 1048603 while task 1048609 was blocked. Both
acknowledged 1048610 after reconnect. Subsequent namespace promotion rejected
stale writes, resumed from checkpoint 1 and converged on identical 11-event
histories with one keyed effect. Promotion follows recovery here. Simultaneous
shard eviction during the write was not exercised. The receiver checks shard
validity before status repeats and again before publishing batch progress.

## Eviction during a blocked history insert

Use history-evicted to call CloseShard(1) on the standby while PostgreSQL
is sleeping on the first node 4 insert. Leave the relay connected and wait
for the old receiver to end. Hold the replacement stream until the old
write drains. Require no covering ACK, zero node 4 rows, a higher range,
next event 4 and no scheduled activity before replay.

[Run 52990402536](https://github.com/auenkr/temporal-rs/actions/runs/52990402536)
found one Rust node before replay despite no covering ACK. Detached shard
writes can outlive a stream and the persistence retry can append SQL history
before the mutable-state range lock. A post-replay count alone can miss this.
At 4c15cde5a shard workflow updates check validity before every store attempt,
including retries. Already running calls retain existing completion handling.

[Run 52991432421](https://github.com/auenkr/temporal-rs/actions/runs/52991432421)
passed 27 tests and both receiver cases. Each sent two non-covering statuses,
closed the old stream, left zero nodes and reacquired range 2 from range 1.
Go replayed 1048609 and acknowledged 1048610. Rust replayed 1048608 and
acknowledged 1048609. Each produced one durable schedule node and identical
five-event histories before promotion, then converged on 11 events with one
keyed effect. The worker allows up to two fully empty polls before retry
eligibility. The first delivered task still has to satisfy every check.
This exercises same-host shard reacquisition with a one-shot insert failure.
It does not prove cancellation of an already executing successful insert.

## Eviction without an injected insert failure

The history-inflight selector runs both the delay-only trigger and the
rollback control. In [run 52992614510](https://github.com/auenkr/temporal-rs/actions/runs/52992614510)
Go passed the delay-only case. Rust left one retired node with no ACK.
Go derives detached writes from the shard lifecycle context. Rust's SQL
existing-branch append used autocommit, so checking only before retries
could not prevent a sleeping insert from committing after CloseShard.

Shard-guarded workflow updates now check ownership again after the SQL
append and before committing its transaction. This lets an invalidated
shard roll back the successful statement. The mutable-state range lock
remains in place. Direct unguarded appends retain the existing path.

[Run 52994093026](https://github.com/auenkr/temporal-rs/actions/runs/52994093026)
at d27f13028 passed all four comparisons and 27 History tests. Without
injected failure both receivers sent two non-covering statuses, drained
with zero schedule nodes and reached range 2 with next event 4. Go replayed
1048609 and acknowledged 1048610. Rust replayed 1048607 and acknowledged
1048608. Each stored one schedule batch and converged on 11 events and one
keyed effect. Rust waited for the statement to finish before rollback.
Go drained sooner. This PostgreSQL same-host test evicts during the insert,
outside the interval between the final ownership check and SQL COMMIT.

## Eviction during deferred commit

The history-commit selector adds a PostgreSQL constraint trigger deferred
until commit. It sleeps on the schedule insert without injecting an error.
CloseShard runs during the sleep. A bounded DescribeMutableState requests
takeover while the relay holds back replay. Sample the durable range,
sleepers and shard queries blocked by the sleeper via pg_blocking_pids.

[Run 52995267471](https://github.com/auenkr/temporal-rs/actions/runs/52995267471)
observed Rust at range 2 with one sleeper and zero blocked shard queries.
The shared range lock in the later mutable-state transaction did not cover
the history commit. For guarded PostgreSQL single-run updates on existing
branches, a1ccd1bb6 now takes the shared range lock first, appends history
and updates mutable state in one transaction, and checks owner validity
before commit. UpdateShard needs the conflicting exclusive lock. This
keeps the durable range stable even after the last in-process check.

[Run 52996315032](https://github.com/auenkr/temporal-rs/actions/runs/52996315032)
passed 27 tests and six comparisons including both earlier eviction cases.
Go canceled its implicit insert and reached range 2 with next event 4 and
zero nodes for the schedule. Rust showed range 1, one sleeper and one
blocked shard query, then range 2 with next event 6 and one schedule node.
Neither retired stream covered the task. Both replayed 1048609, acknowledged
1048610, retained exactly one schedule node and reported zero standby
database deadlocks. Both converged on 11 events with one keyed effect.
This checks same-host takeover under one forced interleaving. New branches,
multi-run writes and other databases retain their previous paths.

## New branch commit and takeover

The branch-commit selector compares initial workflow creation and the
existing schedule batch. Hold event 1 until the run-specific history_tree
constraint trigger is installed. Evict during deferred commit, request
acquisition, and count tree, node, execution with next event 3, current
pointer and database deadlocks before and after replay of the same task.

[Baseline 52997740621](https://github.com/auenkr/temporal-rs/actions/runs/52997740621)
showed Rust at range 2 with one sleeping commit and no blocked shard query.
At acd6cc92d guarded PostgreSQL creates with new branches publish the tree,
nodes, execution and current pointer in one transaction under a shared
range lock. Guarded single-run updates use the same branch insertion helper.
Direct unguarded calls and multi-run updates retain their previous paths.

[Run 52998628356](https://github.com/auenkr/temporal-rs/actions/runs/52998628356)
passed four comparisons and 27 focused tests. Rust held range 1 with one
blocked takeover query, then exposed all four rows at range 2. Go canceled
the create and had none at range 2. Neither retired stream acknowledged
task 1048596. Replay reached 1048597 on Rust and 1048598 on Go, with one
of each row, equal two-event histories and zero reported deadlocks.
This exercises same-host takeover at initial creation. The existing
branch comparison also passed on both receivers.

## Continue-As-New takeover

Guarded PostgreSQL updates at 71a48ebe9 append predecessor batches and
successor batches in order, then update both executions and the current
pointer in the same transaction under the shared shard range lock.
The continue-commit selector runs a deferred commit gate and an injected
rollback after insertion of predecessor node 4. CloseShard runs while the
gate sleeps. Hold back replay until the old stream closes without a covering
ACK and the new owner has acquired a higher range.

[Initial comparison 52999964606](https://github.com/auenkr/temporal-rs/actions/runs/52999964606)
showed the source links only successor event 1 to the predecessor close.
Event 2 is a separate WorkflowTaskScheduled task. Waiting only for the
close ACK can observe a valid intermediate successor with next event 2.
Check the close task ID on replay, then require a covering ACK for the
later schedule task and exactly one successor node each at IDs 1 and 2.

[Run 53001220248](https://github.com/auenkr/temporal-rs/actions/runs/53001220248)
at 5579d352e passed all four Go/Rust cases and 27 History tests. Both
rollback cases retained the predecessor at next event 4 with no close
node or successor. Go also canceled the deferred insert. Rust held range 1
with one blocked takeover query until the commit published the predecessor
at next event 6 and successor at next event 2 as current. All four replays
acknowledged task 1048618 at 1048619, matched both source histories and
reported zero database deadlocks. These tests cover same-host PostgreSQL
takeover for one linked continuation. Other databases were not exercised.

## Continue-As-New across History processes

The continue-process selector runs Go → Go, Rust → Rust, Go → Rust and
Rust → Go standby History replacements against a pinned Go source. Use
a deferred trigger on the predecessor execution update at next event 6.
That places both implementations inside the range-locked mutable-state
commit. After two non-covering statuses, SIGKILL the isolated History
process, confirm exit and launch the replacement against the same database
and port. Keep the old PostgreSQL backend paused until pg_blocking_pids
shows a shard query waiting on that COMMIT while the old range is intact.
Release the gate through a sequence and require a higher range before replay.

[Run 53002535478](https://github.com/auenkr/temporal-rs/actions/runs/53002535478)
at 0f6f46a68 passed all four replacements and 27 focused tests. All showed
distinct History PIDs and blocked database backends at range 1. Before
replay the predecessor was at next event 6, the current successor at 2
and the retired stream had no covering ACK. Each replacement replayed the
original linked task and acknowledged 1048619 for schedule task 1048618.
The successor had nodes 1 and 2 exactly once. Both histories matched the
source. The predecessor execution and close node and the successor tree
and start node retained their xmin values. No deadlocks were reported.

No service change was required. This tests a crash on one host with an
in-flight database transaction surviving the original process. It does
not exercise two simultaneously running History owners or network partitions.
