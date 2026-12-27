# Heartbeat notification inputs beyond signals

Source review against Go 6f1263af, sender candidate 06888350. Independent
fixture branch `t3/history-heartbeat-activity-pair` starts at c3548f66;
recovery run 52071734801 passed separately. The activity-only
preparation commit 7911cdd0 was not dispatched separately.

Go `workflow_heartbeat_notification.go:50` and Rust mutable state's
`first_heartbeat_input` agree on all 25 types: three signal, three cancel,
one timer, seven child, seven Nexus and four activity outcomes. Neither
includes ActivityTaskStarted. An activity heartbeat changes progress, not
an eligible history event. No missing activity completion sender was found:
`engine/activity.rs:350` calls `persist_activity` (activity_failure.rs:91),
then `persist_update` (workflow_task_completion.rs:478) and active
`Lease::persist`. An outstanding workflow task prevents redundant scheduling,
not persistence. Active timer, child/external and Nexus writes also use the
lease path (timers.rs:126, child.rs:157, external.rs:322, nexus_start.rs:185,
nexus_cancel.rs:114, nexus_completion.rs:110). This does not prove every
producer emits the expected event or test reset/replication writes.

Concrete gaps: Go counts eligible and estimated-first inputs by event type
even when disabled, plus inflight and latency; the Rust candidate only records
result counters without the trigger event tag. Admitted Updates use a separate
registry transition, not this enum. Neither that path nor terminal activity
failure, timeout, cancellation, timers, child or Nexus delivery is established
by the existing signal pair. No production change based on inspection alone.

The extra enabled/capable cell schedules activity 5 and signals outside a
started task to open workflow task 8. With a ready control poll, activity
start and heartbeat must yield zero ingress for 2.5s. Completion must deliver
the exact current workflow token before a later signal, which must not send
again. Check one total ingress, zero outbound inserts and 16 history events.
Go `historybuilder/event_store.go:532` moves terminal activity events to the
end on flush: activity start 10, later signal 11, completion 12 linked to 5
and 10. This is history ordering, not arrival order. The probe does not assume
the activity start is persisted separately from its completion.

## Six input cells (passed in 52072256295)

Coordinator confirmed the isolated pair at 93b536fd passed all six cases.
This supersedes the initial source-only assessment for those cells, not for
other terminal outcomes, Nexus or Update admission.

`t3/history-heartbeat-inputs-run` uses one paired job with the original signal
controls and six additional cells. Only History changes. Each input runs with
capability true and false at rollout 100, using a fresh run, ready control
poll and a committed PostgreSQL buffer before the later signal. Require the
exact current token before sending that signal in positive cases; count
Matching ingress through closure (one versus zero) and check no outbound task.
Both traces must contain all six passing markers. No recovery fault injection.

Child start 6 itself schedules the parent task started at 8; complete the child
only after that poll. Require the later signal at 10 and reordered terminal
event 11 linked to initiation 5, start 6 and the actual child run. For a timer,
start `wake` at 5 with an eight-second delay and open the task with signal 6.
Require fired event 10 linked to 5, then later signal 11. Both close at 15.
The timer needs task and control poll readiness before firing; a slow runner
can fail that precondition. No claim about timer precision or disabled rollout
for these three families. The original runs remain on their own branches.
