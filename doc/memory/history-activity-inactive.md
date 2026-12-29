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
It does not cover a real failover.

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
