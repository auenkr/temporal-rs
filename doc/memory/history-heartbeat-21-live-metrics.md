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
