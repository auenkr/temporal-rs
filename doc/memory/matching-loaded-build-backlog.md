# Loaded build IDs in partition reports

Base `b4d3a0548` pins Go `6f1263af4e13f70502187053004d4680d582e043`.
The release audit at `bef6b20a2` pairs 44 RPCs by caller and status.
An OK response can still describe the wrong physical backlog.

In Go's `service/matching/task_queue_partition_manager.go`, `describe`
checks loaded V2 IDs and both version string formats before parsing an
unknown selector. Rust previously checked only the older version format
before parsing. An assigned V2 ID like `legacy:blue` then selected a
different physical queue with the same response key and zero tasks.
The fix changes lookup only. No task records or persistence keys change.

The Matching describe Actions fixture adds a workflow task to partition 1
of an isolated family per owner. It requires one entry and one backlogged
task for that ID, then compares normalized protobufs. Existing disposable
database and peer guards apply. This case assumes only one loaded queue
matches the string. Go map iteration gives no stable tie breaker if two
loaded queues share the same external name. Actions 52581960493 passed at
`849ad7b0d`, including this case.

## Version sets, sticky partitions and idle partitions

Go differences found by reading `describe`, `getPhysicalQueue` and
`getVersionedQueue` in the same file, on branch `t3/claude-matching-backlog`:

- A task of a version set is stored in the unversioned queue; the queue of
  the set only matches it. Go has no name for a set in the response, so a
  loaded set is described as the unversioned queue under the empty key.
  Rust described the queue of the set under that same key, which could hide
  the real backlog from DescribeTaskQueuePartition, the partition scaler
  and `approximate_backlog_count`.
- `__unversioned__` as a build ID selects any loaded queue without a
  deployment. Without one, it is an ordinary build ID.
- Partitions without versioning (sticky, worker commands) reject versioned
  queues with Internal. Rust created one, with the same database name as
  the default queue of that partition.
- Describing with `OnlyIfLoaded` marks nothing alive, and otherwise only
  the described queues. Rust always marked the default queue when it looked
  up a versioned one. The scaler describes this way, with version names, so
  its polls could keep idle partitions loaded. ForceLoadTaskQueuePartition
  does not mark a loaded partition alive in Go either.

Use `Manager::physical` for tasks and polls, and `physical_unmarked` for
reports.

The fixture tests idle partitions 5 and 6, above the read count of 3. A root
that is loaded again loads the partitions below it, which would hide the
unloading. `describe.yaml` sets an idle time of 8 seconds for those queues only.
Matching serves metrics on 9097 for `EVALS_SCENARIO=matching_describe`.

Metrics reporters turn `-` into `_` in tag values: queue `set-go` is
reported as `set_go`. Go also failed the first gauge check because of this.

Results on Actions:

- 52585083653, `9fffcef46`, new cases without the fix: Go passed all but the
  gauge check. Rust failed the version set, `__unversioned__`, sticky and idle
  cases. The gauge check was wrong then, so Rust's old gauge was never measured.
- 52588706071, `d5ef0b057`: comparison passed, including the gauge. Idle
  partitions unloaded after about 8.0 seconds in Go and 8.1 in Rust.
- 52588634399, `d5ef0b057`: Clippy, unit tests, Go reference cases and
  backlog interop on SQLite, PostgreSQL and MySQL passed.

Limits:

- The comparison swaps Matching only, on PostgreSQL.

## Eager grants and worker commands

Branch `t3/claude-matching-eager-liveness`, on top of the branch above. When the
default queue of a partition is idle, the whole partition unloads, so marking
it alive for too many requests keeps idle partitions loaded.

Mismatches, both confirmed against Go and fixed:

- `GrantEagerDispatch` marks only the queues whose backlog it reads: the granted
  one, and the default queue if the version is current or actively ramping. Rust
  marked the default queue for every versioned item. `eager_targets` now uses
  `physical_unmarked`; `backlog_priority` does the marking.
- For tasks, Go resolves the queue first and marks the default queue only if that
  worked. Rust marked it first, so Nexus tasks that a worker command partition
  rejects (its family has a current version) kept it loaded. `Manager::physical`
  now marks after the lookup.

Worker command behavior that already matched: versioned describe selectors fail
with Internal, eager grants with InvalidArgument, a command without a poller times
out about 100 ms before its deadline (1 second for other Nexus tasks), and a
versioned worker gets commands from the default queue and can answer them.

A worker command partition has the same `PartitionKey` as the Nexus root of its
family, in Go and Rust. Whichever loads first serves both. The first version of the
check used one family for both and failed for Go too. Use separate families.

The check polls every 1.3 seconds. With 1 second, requests met the 8 second idle
time and could load the partition again before the check saw it unloaded.

Results on Actions:

- 52595487367, `37f6d9ca0`, the final check with the fix reverted: Go passed. Rust
  kept both partitions loaded for the full 40 seconds and failed only that.
- 52595423790, `0d891914e`: comparison passed. Partitions with grants for another
  version unloaded after 9.1 (Go) and 9.2 seconds (Rust), with rejected commands
  after 8.9 and 9.0. Grants for the current version, unversioned grants and
  versioned Nexus tasks kept theirs loaded for 20 seconds in both.
- 52593303890, `4a8676acf`, same Rust code: Clippy, unit tests, Go reference cases
  and backlog interop on SQLite, PostgreSQL and MySQL passed.
- 52593210022 and 52593258359 failed because of the shared family described above.

Limits:

- The comparison swaps Matching only, on PostgreSQL, with one Matching host. It
  calls Matching directly, not through History.
- A ramping version and rejections caused by assignment rules or version sets were
  only compared by reading.

## Waiting tasks

Branch `t3/claude-matching-moved-task-liveness`, on top of the branch above.

A task for the current version is stored in the default queue and moved to the
queue of that version by `AddSpooledTask`. While it has no poller, it gets there
again after each forward attempt (child partitions) or validation (root), at most
`matching.backlogTaskForwardTimeout` (60 seconds) apart. The default idle time is 5
minutes. Go's `AddSpooledTask` marks nothing alive. Rust marked the default queue
each time through `physical`, so one waiting task kept its partition loaded.
`add_spooled_task` now uses `physical_unmarked` for both of its lookups.

So `physical` is only for new tasks, queries, Nexus tasks and polls.

The check stores a task without a poller in partition 5 of a family with a current
version, with 2 seconds between forward attempts and 8 seconds idle time. The task
must count for the version, the partition must unload, and the task must still be
counted after it is loaded again.

Results on Actions:

- 52597918234, `67de8bcd9`, new check without the fix: Go unloaded after 8.1
  seconds. Rust stayed loaded for the full 30 seconds and failed only that.
- 52597963823, `398087d7a`: comparison passed. Go unloaded after 8.1 seconds and
  Rust after 8.2, and both kept the task.
- 52597972377, `398087d7a`: Clippy, unit tests, Go reference cases and backlog
  interop on SQLite, PostgreSQL and MySQL passed.

Limits:

- One Matching host, called directly, on PostgreSQL. Only a child partition and a
  current version were run; validation on the root uses the same function.
- The other lookup, which stores the task of a pinned activity again in the queue of
  its version, was changed to match Go by reading only.
- Delivery to a poller, the root and the move of pinned activities are covered by the
  next section.

## Delivery after a reload

Branch `t3/claude-matching-reload-delivery`, on top of the branch above. It only adds
a check (`inspectDelivery`). No mismatch was found that needs a change in Rust.

The check uses real workflows and activities, since History has to accept the start
of a task. They belong to a parked task queue without pollers, and the test adds their
tasks to the root and partition 5 of another family. It waits until all four
partitions (workflow and activity) are unloaded, and then polls with a versioned
worker. The family has one read partition, so that a root does not load others.

| Tasks | Stored in | Go | Rust |
| --- | --- | --- | --- |
| Workflow tasks for the current version, two of six started before the unload | default queue | each once | each once |
| Pinned activities, version registered while unloaded | default queue, moved to the pinned queue after the reload | each once | each once |
| Pinned activities, version known | pinned queue | each once | each once |
| Nothing left, loaded again | | empty, backlog 0 | empty, backlog 0 |
| Workflow tasks and moved activities stored by the other server | both | each once | each once |

History refuses to start a task twice, so a second dispatch never reaches a poller. It
only shows in `tasks_dropped` with reason `invalid`. The check adds a copy of a started
task on purpose to see that this is counted.

Go dispatched two started activities again in each of the four runs below, and in two
of the three later crash runs (not in 52609959879), so it depends on timing. Rust did
so in none. In the first run the Go log shows a second instance of the pinned queue of
partition 5 starting while the idle one stops, and `Activity task already started`
twice after the next reload. Go removes a versioned queue from its partition before it
saves the ack level, and its matcher still runs meanwhile. That a waiting task then
loads the queue again, and the new instance keeps the old ack level, is inferred from
the code. Rust uses the same order, so it may redeliver too. Why it did not here was
not traced. No task is lost by this, so Rust was not changed, and the check logs the
number instead of comparing it. A steady rise in Rust would only show in the log.

Do not poll for activities before the version should be registered: the poll itself
registers it.

Results on Actions:

- 52601443464, `ae6112da8`: all deliveries correct. Failed because the check wanted
  no redelivery from Go either.
- 52603483590, 52603482670 and 52603488053, `c7c71aa74`: comparison passed.

Limits:

- One Matching host on PostgreSQL. Tasks are added and polled directly in Matching.
  Frontend, History and Worker are Go.
- Takeover here is a graceful stop. For a crash see the next section. At most 6 tasks of a type wait at once.
- Pinned workflow tasks, ramping versions, sticky queues and the fair backlog were
  not run.

## Takeover after a crash

Branch `t3/claude-matching-crash-delivery`, on top of the branch above. It only adds a
check (`inspectCrash`). No mismatch was found that needs a change in Rust.

Matching is killed with SIGKILL and replaced by the other implementation, Go to Rust
and then Rust to Go. The ack level is normally saved about once a minute and on a
graceful stop, so after a crash the next owner can read tasks again that were already
started or moved. Two things are counted separately:

- Worker-visible: a poll returns a task token. A second one for a task is a duplicate.
- Internal reoffer: Matching offers the task again, History answers that it is already
  started, and Matching drops it. It only shows in `tasks_dropped`, reason `invalid`.

Before the crash each family has tasks on the root and partition 5. One poll round
starts two workflow tasks and two activities. Results, the same in both directions and
in all three runs:

| Tasks | Waiting at the crash | Returned to a worker | Internal reoffers |
| --- | --- | --- | --- |
| Workflow tasks for the current version | 4 | each once | 2, as many as were started |
| Pinned activities, 4 moved from the default queue and 4 stored in the pinned queue | 6 | each once | 6, as many as 2 started and 4 moved |
| Pinned activities, version registered only after the takeover | 4 | each once | 0 |

No started task was returned to a worker again. A second poll round was empty and the
backlog was 0. The other services kept their processes.

The four extra activity reoffers fit the move: the default queue's ack level was not
saved, so the new owner moves those tasks again and a second copy exists. Only the
totals per type and partition are measured, not which task was dropped. The split
between the partitions varies by run. The check accepts from 1 up to the number of
started and moved tasks, since an ack level saved just before the crash lowers it.

Results on Actions, all for `12531bd99` and all passed: 52606993200, 52609953849 and
52609959879.

Limits:

- One Matching host on PostgreSQL. Tasks are added and polled directly in Matching.
  Frontend, History and Worker are Go.
- The crash happens between polls. For a crash after History records a start but before
  the worker gets the reply, see `matching-start-loss.md`. A crash during a write or a
  move was not tested.
- Pinned workflow tasks, ramping versions, sticky queues and the fair backlog were
  not run.
