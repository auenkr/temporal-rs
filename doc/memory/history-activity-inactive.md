# Activity start in an inactive namespace, and retry errors of the timeout loop

## Start

Go's `recordActivityTaskStarted` calls `GetActiveNamespace` after the checks for a closed,
future, already started or obsolete task, and before it answers a replay of the same
request. Rust checked at the same place but returned Unavailable "standby activity poll"
instead of NamespaceNotActive with the namespace and both clusters. Clients retry
Unavailable but not NamespaceNotActive (`common.IsServiceTransientError`), so Go Matching
repeated the call in vain. Rust now uses the same `active_namespace` as the other requests.

Paired scenario: `history_activity_inactive`. It has one cluster and no replication. The
`TriggerNamespaceMutation` RPC of History creates a global namespace that only lists
`active`, and then names `other` as its active cluster. The failover version stays 1,
because `active` owns it and versions of unknown clusters are treated differently. Both
sides must reject the valid start and the replay, prefer the errors about obsolete tasks,
leave the activities unchanged, and accept both requests once the namespace is active again.
The next section covers a real failover.

## Start across a real failover: no divergence

`ACTIVITY_INACTIVE_START=true` with `evals global-restore` (`activity_inactive_start.go`,
workflow `history-activity-failover-start.yml`, manual, probe `history`) runs two clusters with their own
databases and real replication. It calls `RecordActivityTaskStarted` directly on both
History services, before and after a failover (version 1 to 2) and after failing back (11).
The modes are all Go, Rust History on the first, on the second, and on both clusters.
Frontend, Matching and Worker are Go. Go and Rust agree that:

- the inactive cluster rejects valid starts and replays with NamespaceNotActive, but first
  reports closed, finished, future, obsolete and already started tasks. The stored
  activities and the next event ID do not change;
- the request ID of a start is not replicated (`UpdateActivityInfo` does not copy it). A
  replay on the other cluster is therefore "already started", before and after the
  failover. Back on the cluster that accepted it, the replay succeeds again;
- the old owner accepts nothing after its first rejection, and the new owner rejects
  nothing after its first start. The start is stored once, with the version of the new owner.

For a moment both or neither may accept, because each History refreshes its registry on
its own. During that moment the new owner can answer NamespaceNotActive with the namespace
**ID** instead of the name. The workflow was loaded with the old version, then the namespace
check passed, and the version check at the end of the transaction failed
(`closeTransactionWithPolicyCheck`, in Rust `check_active`). This is not a Rust defect: Go
gave the same answer in both failovers of the run below. Comparisons must allow for it.

Limits: `history.enableTransitionHistory` is off, as in the other failover comparisons, so
state-based replication is not covered. Neither are standalone activities or a lost cluster.
The next section covers retried attempts through Matching.

## Retried attempts through Matching: waiting tasks now run at once after a failover

`ACTIVITY_MATCHING_START=true` (`activity_matching_start.go`, probe `matching` of the same
workflow) polls Matching in both clusters while retried activities fail over and back.

**Divergence, fixed.** A queue task of an inactive namespace waits with a growing backoff of up
to 3 minutes. When a namespace becomes active, Go makes all its waiting tasks due
(`registerNamespaceStateChangeCallback` calls `FailoverNamespace` on every queue). Rust had
`Rescheduler::reschedule_namespace`, but nothing called it. An attempt that had been due for
about 100 s reached Matching of the new owner 27 ms after the failover with Go History, and 36
and 40 s after it with Rust. `QueueEngine` now registers the callback for the queues of a shard
and removes it in `stop`. This applies to all History tasks that waited, not only to activities.

Equal on both sides, and easy to mistake for a defect:

- Matching of an inactive cluster answers polls only with queries (`PollForQuery`). It does not
  call History, and keeps the task without storing it again. NamespaceNotActive from a start can
  therefore only come from a poll that races with the failover;
- heartbeat details, attempt, failure and scheduled time survive both moves. Tokens of older
  attempts are NotFound, and history gets one start and one completion for each activity;
- an attempt can start **before its backoff ends** after a failover, see below.

### Overdue retries in both directions, also with Rust Matching

The probe lets a retry become 90 s overdue before the failover and again before the failback. It
measures from the call of `UpdateNamespace` to the `CreateTime` of the task that Matching of the
new owner stored. That includes the refresh of the namespaces, every second in this fixture.
Seconds in runs `52613645097`, `52618234670` and `52620687737`:

| Rust services, in both clusters | Failover | Failback |
|---|---|---|
| none | 1.00, 1.03, 1.69 | 0.78, 0.77, 0.19 |
| Matching | 0.78, 0.83, 1.46 | 0.59, 0.60, 0.08 |
| History | 1.26, 1.20, 1.64 | 0.03, 0.94, 0.42 |
| History and Matching | 1.30, 1.13, 0.74 | 0.87, not reached, 0.53 |

The refresh dominates, so do not rank the modes by these numbers. They only show that nothing
waits for a backoff (at most 10 s is accepted). Rust Matching needed no change. Before the fix of
History only the failover was measured, not the failback.

### Early start: the same in Go and Rust

The transfer task of attempt 1 waits on the inactive cluster while the activity is not started.
It is looked at when it arrives and again after 2.4 to 3 s. If the activity is started then, the
task goes away. If attempt 1 has failed by then, the activity is not started again, and the task
stays, because both sides check its stamp and version but not the attempt. At the failover it
becomes due and dispatches attempt 2 at once, whatever is left of the backoff.

Matching of the new owner got such a task 56 to 57 s before the backoff ended, about a second
after the failover, and a worker started the attempt 40 s early (the probe polls later). An
overdue attempt gets two tasks at the same moment, from the transfer task and the retry timer;
Matching starts one and drops the other. All four modes do this in run `52620687737`, and the
probe now requires it.

The earlier Go Matching comparison saw starts about 42 s early with either Go or Rust
as the new History owner. It measured overdue dispatch only on the first failover.
Whether the transfer task survives is a race. In earlier runs the early start was missing with
Rust History in both clusters (`52607825187`, `52613645097`, and `52618234670` with Rust Matching
as well), because the activity was seen as started at one of these looks. That looked like a
divergence but was timing: the probe now lets the inactive cluster look before attempt 1 starts,
and fails it before the second look. Comparisons must not require the backoff after a failover.

Limits: Frontend and Worker are Go, with one partition and unversioned workers. Rust Matching runs
in both clusters or in neither.

## Timeout loop: no change

`processSingleActivityTimeoutTask` ignores an error of `RetryActivity` and leaves the
activity alone; if nothing else changed the timer task is dropped. Rust returns the error,
which keeps the task. Read from both sources, neither can get an error there:

- the workflow runs: checked before the loop, which does not close it;
- the activity is pending: looked up just before the retry;
- a workflow rule that cannot be evaluated is logged and skipped on both sides;
- pausing by a rule only fails if the activity is missing or already paused, or if a list of
  strings cannot be encoded as a search attribute. Go logs this one as well;
- scheduling the retry only changes memory.

So there is nothing to compare from outside, and no divergence to correct. Dropping the
timer on an unexpected error could leave an activity without a timeout, so Rust keeps the
stricter behaviour. An error of adding the timed-out event is returned on both sides.

## Evidence

Run `52595241205` on `df0326e94` passed: format, Clippy and tests of `temporal-history`,
and the `history_activity_start` and `history_activity_inactive` comparisons. All six
answers while inactive matched on all-Go and with Rust History. The force, metrics, by-ID
and terminal comparisons were not repeated; they last passed in `52592487896`.

Real failover: run `52598321058` on `5b2dc4efc` passed except with Rust on the second
cluster, where the probe did not yet allow the namespace ID described above. Run
`52599919087` on `c2a2e1294` passed in all four modes, with 25 rejections checked in each. No
Rust code changed for it, so the checks of `temporal-history` were not repeated.

Matching: run `52602293505` on `34ea13c59` failed in all modes, also with Go only, because the
probe expected the inactive Matching to store the task again. Run `52603544601` on the next probe
passed with Go as the new owner and failed with Rust, by the delay above. Run `52607825187` on
`833f9ce0a` has the fix and passed in all four modes, with 37 to 52 ms from failover to dispatch.
Run `52607824893` on the same commit passed Clippy, 498 tests of `temporal-history` and all six
one-cluster comparisons, but its format check failed on one line, corrected afterwards.
Run `52611124102` on `24b8a225f` passed format, Clippy and the tests of `temporal-history`.

Rust Matching: in run `52613645097` on `cb18b1d11` the probe passed in all modes, but the jobs
without Rust Matching failed on a wrong count of servers in the workflow. Run `52618234670` on
`579f2c70a` passed except with Rust History and Matching together, by the race of the early start.
Run `52620687737` on `37eb55d17` passed in all four modes. No Rust code changed since
`24b8a225f`, so format, Clippy and unit tests were not repeated.
