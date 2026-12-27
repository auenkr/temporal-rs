# Heartbeat gate evidence and live comparison

Coordinator reported 52074055281 passed at bf0da0d8. Its workflow requires
Go PASS lines for TestBuildWorkflowHeartbeatNotificationRecordsResult,
TestHandleWorkflowHeartbeatNotification, TestSendWorkflowHeartbeatNotification,
TestRecordWorkflowHeartbeatNotificationAsyncSuccess and
TestSendWorkflowHeartbeatNotificationDisabled. Rust requires dispatch_metrics,
suppressed_dispatch_metrics and bounded_result_labels. Both owners require the
13 original delivery markers. Rust reload and rollback must each pass by exact
name. These are capture tests, not evidence for live Update labels, successor
tokens, replacement cases, or the new 21-case output.

On 6b680f25, only History exposes a disposable loopback Prometheus endpoint.
Check both owners against the same cumulative counters and histogram sample
counts in a fresh process. Tally sanitizes `whn-enabled` to `whn_enabled`.
Four token cases each admit A, repeat A and admit B. Expect eight buffered
UpdateAdmitted samples, not twelve; the speculative seed arrives while idle.
Only the two Update-first cases are first inputs and accepted dispatches.
ActivityTaskCompleted, ChildWorkflowExecutionCompleted and TimerFired each have
two inputs, both first, with one accepted RPC, one unsupported result and one
latency sample. Counts check aggregate duplicate suppression, not per-ID labels.

Expected starts and completions: 1 ordinary + 4 successors + 3 capable event
cases + 2 faults + 2 recovery attempts + 2 capable retries = 14 each. Require
stage alone in the Rust capture (Go already checks exact maps), allowing the
service_name base label in live exposition. No raw scrapes are logged. Require
21 distinct cases per owner separately from five metric summaries, and check
the reusable count output as well as the regression-gated scenario output.
This is a new isolated verification request, not a combined pass.

## Source check while 52077875968 is queued

Coordinator confirmed the five Go, three Rust and two regression PASS records
in 52074055281. Do not attribute the following exporter expectations to it.

Pinned Go 6f1263af creates a separate Updater for each direct RPC
(`service/history/history_engine.go:742`). In `api/updateworkflow/api.go:268`
only a new registry entry behind a started task sets `bufferedForWHN`.
`workflow/update/registry.go:250` returns true for an existing ID. The second A
therefore does not count, even though its RPC succeeds. OnSuccess records before
waiting for the requested lifecycle stage (`api/updateworkflow/api.go:532`).
Across four runs there are 14 calls: 8 fresh buffered admissions, 4 duplicate A
calls and 2 idle seeds. The sent seed does not block A (`update/update.go:602`,
`needToSend(false)` matches admitted only). B sees unsent A. Signal-first A
sees a buffered signal. This predicts two first Updates, both Update-first.

`go/tests/workflow_heartbeat_notification_metrics_test.go:219` checks the
UpdateAdmitted spelling, namespace and WorkflowContext. Lines 304 and 461
cover TimerFired, ActivityTaskCompleted and ChildWorkflowExecutionCompleted
input labels. These tests are outside the five selected Go tests. Go passes
the first eligible event's String() into Build and Send, not the enum-map
constant used in the isolated send test. The default Tally sanitizer in
`go/common/metrics/config.go:209` replaces hyphens; the reporter flushes every
second. Rust's default sanitizer and EventType shorthand agree for these names.

Limits of the live assertions in d02078d3:

- `duplicates=0` is inferred from eight total samples plus the workflow checks.
  The scrape does not isolate a per-request delta; an overcount and undercount
  could cancel. Seed exclusion and first-input attribution are also aggregate.
- `WorkflowExecutionSignaled` is not a tracked event in the live map. Signal,
  fault, recovery and replacement markers establish behavior, not their exact
  event/result labels. Untracked labels and other namespaces are skipped, so
  extra mislabelled series can coexist with correct totals undetected.
- `dispatch_inflight` has no event label. Fourteen is a process-wide count of
  sender attempts, not Matching arrivals; the dropped recovery attempt counts.
  The live check removes service_name without asserting its value or presence.
  The isolated handler captures, not the scrape, enforce stage-only maps.
- Live latency checks histogram observation counts, not elapsed durations.
  Accepted and unsupported result counts for each event family come from
  separate capable/incapable cells but are not identified by workflow ID.
