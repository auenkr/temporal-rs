# 21-case heartbeat audit — source only

Compared 6b680f25 with fetched `wip/m2-history-backoff` at
3a4f423d0a978bc03644b8d31382048c9d0f0034. M2 already contains f794f0fb and
3921a175 (sender and gates). Relative to deacedc6, M2 has no changes to the
candidate's modified workflow, scenario or Rust files and no colliding new
fixture files. Its `evals/cmd/evals/main.go:362` still selects HistoryHeartbeatDispatch.
Use c46c41df, 7bbab943, 6b680f25 in order, not the isolated callers or the
old sender picks. No selector or notifier call-site conflict found by inspection.
The existing 13-marker workflow emits the same `history_heartbeat_dispatch`
output as the 21-marker candidate. The output alone cannot establish coverage:
check the head and both 21-marker trace confirmations. No combined run claimed.

## Capture gaps

All five metric names have capture assertions somewhere, not a matching
event-by-event comparison. The paired workflow reads delivery markers and
owner manifests, not metric samples from either live process.

- `buffered_input` and `estimated_first_buffered_input`: Rust rollback checks
  `WorkflowExecutionSignaled` and `WorkflowContext`, not namespace. Subsequent
  signals check totals only. No capture from the actual `Lease::release`
  `UpdateAdmitted` path proves duplicate exclusion or first-input ordering.
  The five selected Go tests in `service/history/workflow` do not run the
  separate `go/tests/workflow_heartbeat_notification_metrics_test.go` suite.
- `dispatch_latency` and `results`: Go `TestSendWorkflowHeartbeatNotification`
  supplies the enum map name for a signal, not the production `.String()`
  shorthand. Rust `dispatch_metrics` supplies `TimerFired` directly. Neither
  verifies the actual buffered event to sender handoff against the other.
  The activity, child, timer, successor and retry markers do not assert labels.
- Pre-dispatch `results`: Go build tests use `WorkflowExecutionSignaled` and
  the handler tests include `TimerFired`. Rust `suppressed_dispatch_metrics`
  injects `UpdateAdmitted` without namespace, checks the event only on the
  unsupported result, and checks the build-error result code but not its tags.
- `dispatch_inflight` intentionally has stage only, not event labels. Go checks
  the exact tag map; Rust checks stage and absence of `event_type` but would
  accept an accidental namespace tag. No event label should be added here.

These are evidence gaps, not demonstrated production label mismatches. Go
uses event `.String()` and Rust `go_name()` on the same eligible event list;
both use the literal `UpdateAdmitted` for a newly buffered Update. A useful
next assertion would join input and send captures for the same event and
namespace, and check stage-only tags separately, including no RPC samples
for a suppressed attempt.
