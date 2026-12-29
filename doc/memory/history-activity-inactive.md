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
workflow `history-activity-failover-start.yml`, manual) runs two clusters with their own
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
state-based replication is not covered. Neither are starts through Matching, standalone
activities, retried attempts or a lost cluster.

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
