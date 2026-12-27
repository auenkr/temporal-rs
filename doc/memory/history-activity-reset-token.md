# Paused reset and worker token reuse

The existing retry comparison rejects a real attempt-one token once attempt two is delivered. The admin reset fixture does not replay the original worker heartbeat after ResetActivity returns the attempt to one. The new isolated pair tests that combination, without editing or synthesizing either token.

Go `api/activity_util.go:IsActivityTaskNotFoundForToken` and Rust `engine/activity.rs:valid_attempt` check started state, attempt and version. The observed result is consistent with reusing the attempt number and version. The stamp on queued work does not itself establish worker heartbeat rejection.

Require exact NotFound and unchanged activity before reset and while reset remains paused. After unpause, require distinct attempt-one delivery with preserved heartbeat. Use the Go SDK client's RecordActivityHeartbeat with the original and replacement handles returned by public polls. Verify previous progress before writing on the initial owner, Go takeover and restored owner. Compare the three normalized outcomes against all-Go: success must overwrite progress on the same start; typed NotFound must preserve the entire activity. Complete only with the replacement via SDK CompleteActivity and decode its result after Go takeover. The setup, pause/reset and negative controls retain public RPCs; this is a workflow-backed activity, not a standalone activity execution. No claims about old-token completion, cancellation or failure.

## Evidence and operational risk

Coordinator confirmed Actions `52073822290` passed at `a34ed07c888676e59912fda5b698093461406d31` with pinned Go `6f1263af4e13f70502187053004d4680d582e043`.

- All-Go: the original heartbeat returned NotFound without changing state before reset and while reset remained paused. After the replacement wrote `replacement-0`, the original heartbeat returned OK and persisted `original-0`.
- Rust History with Go peers: the same two unchanged NotFound controls and the same `original=OK persisted=original-0` overwrite after replacement.
- The passing comparison also required prior progress on takeover and restoration, identical normalized phase results, replacement completion and rejection of both tokens after closure. Individual phase 1 and 2 response lines were not supplied; do not infer their exact values from phase 0.

This is shared behavior, not a Rust-only discrepancy. A delayed heartbeat from earlier work can overwrite the replacement's checkpoint after attempt reuse, potentially causing a later retry to resume from outdated progress. Do not treat pause/reset as revocation of an outstanding worker handle. Quiesce the earlier worker and its heartbeat sender before resuming when checkpoint integrity matters. No runtime change or claim of old-token terminal acceptance.

## M2 regression integration

1. On `069c3cb6`, keep the existing pause/reset helpers. Import `evals/internal/scenarios/history_pause_heartbeat.go` (blob `8b205144b2cc3a43bd164ecc8de2951684943739`) for `pausedRetry` and `history_activity_reset_token.go` (blob `0e39b6225b37dadde882437414b68a581fca461f`) from the tested revision. Neither file is on that M2 base. Do not replace `pause.go` or reapply runtime settings.
2. Register only `history_activity_reset_token` → `scenarios.HistoryActivityResetToken(impl["history"])`. Use the `reset_token` mode from the tested shared runner with `config/matrix.yaml`, `EVALS_RETRY_STAMP=false`, fresh databases and Go peers. M2 lacks the shared runner; port only that mode and common checks, not unrelated selectors or the isolated workflow's branch filter and unrelated file pins.
3. Require the exact singleton scenario, executable checks, `go $side go` takeover sequence, four rejection lines, three phase lines and one completion line per leg. Diff the normalized observations. For a fixed-baseline regression, also assert the phase-zero `replacement=OK original=OK persisted=original-0` line independently on each leg so a shared behavior change is visible. The original pair compared both sides rather than hardcoding that result.
