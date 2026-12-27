# Activity scenario registration and heartbeat precedence

Source audit only. Retry comparison `1ea175e62cc82697385f17823f85749a718b6553`
was reported queued as `52063333604`. No compile or runtime result inferred.
Pinned Go gitlink and inspected checkout: `6f1263af4e13f70502187053004d4680d582e043`.

## Registration and response types

- `evals/cmd/evals/main.go` selects a singleton at runtime, not by adding
  activity probes to the package initializer for `scenarios.All`. By-ID and
  paused heartbeat are factories accepting the original History implementation;
  administration and validity (`321623fb`) use the same pattern via `pauseScenario`.
- Terminal, start, direct force and public force (`7b8283fe`) are `Scenario`
  values. Their identifiers occur only at their declarations in the scenarios
  package on that tip. No return dependency to those variables was found.
  Keep scenario names literal or pass them into helpers; reading the owning
  variable's `.Name` from a helper reachable in its initializer risks a cycle.
- The raw Frontend heartbeat returns a workflowservice response. Go Frontend
  copies cancel, pause and reset flags from the separate History response
  (`service/frontend/workflow_handler.go:1543`). Do not compare these different
  protobuf types with `proto.Equal`. Start replay compares two History
  `RecordActivityTaskStartedResponse` messages, not a public poll response.
- History `DescribeMutableState` returns a wrapper; its database state's
  `GetActivityInfos` is `map[int64]*persistence.ActivityInfo`. The retry helper
  returns that pointer plus error, including nil on absence. Validity uses
  `IsActivityTaskValidResponse.GetIsValid()`; a nil response yields false, so
  the explicit non-nil guard on successful negative probes is essential.

## Why the late heartbeat must not mutate state

For normal-sized workflow activity tokens, see Go
`service/history/api/recordactivitytaskheartbeat/api.go` and
`service/history/api/activity_util.go:58`:

1. Resolve an omitted run ID, acquire the workflow, reject closed execution,
   then resolve by-ID only when scheduled ID is empty. Missing by-ID has its
   own error. An absent event at or beyond next event ID takes the stale-state
   path before ordinary task-not-found handling.
2. For an existing activity, heartbeat passes nil for the completion-by-ID
   exception. An empty started event rejects first. For a scheduled-ID token,
   a mismatched attempt rejects next. When both start versions are set their
   comparison decides; otherwise the legacy nonempty token version is checked.
   This helper does not validate a dispatch stamp or use pause as a rejection.
3. Only a valid token reaches the pause/reset/cancel flags and progress write.
   Thus a paused **running** current token succeeds with pause set. A prior
   token during paused retry fails first because start state is cleared, not
   because pause or the stamp changed. After redelivery the old token instead
   fails the attempt check. After completion on a running workflow the former
   scheduled ID is absent and below next event ID.

All three rejection paths can yield the same task NotFound. The status alone
does not prove which guard ran. Inspect persisted start state, attempt, stamp,
and heartbeat details/time together. The supplement compares the whole stored
activity around rejection; if that fails, inspect unrelated timer changes
before attributing a heartbeat write. Compare the retry stamp **before**
unpause, which independently increments it. If enabled mode alone fails, first
confirm the Go baseline delta and effective Rust dynamic-config binding.
Oversized payloads can be rerouted by Frontend and are not this test.
