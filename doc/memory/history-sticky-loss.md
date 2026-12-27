# Missing sticky poller versus sticky timeout

Go 6f1263af Matching treats a sticky queue with no recent poller as unavailable.
History's active transfer executor resends the original schedule to the normal
queue with the sticky TTL. This is different from a schedule-to-start timer:
if nobody polls either queue, the timer records a timeout with no started ID,
clears sticky state and schedules a new normal task without increasing attempt.
Existing matching_query probes query fallback, not workflow-task delivery.

`History sticky worker loss` uses the sticky reset fixture's raw worker but
never resets or polls the unique sticky queue. Signal with neither queue being
polled, then replace History while the 30s schedule is outstanding. A direct
read must still see the original sticky task on the replacement. Wait for the
SQL replacement before polling, then check full replay, event timestamps and
scheduled/started linkage. Rebind and signal with a normal poll already open:
the original sticky schedule must start without timeout or rescheduling within
the 15s poll budget. Both paths check persisted clearing. This models absent
pollers, not session binding, a worker crash mid-task or a Matching restart.

Stacked on 8f0ec60e. Only the `history-sticky-loss` scenario is selected for
this branch. Require both manifests and two takeover traces per side in the
artifact of that name. Actions verification pending.
