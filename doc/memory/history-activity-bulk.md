# Bulk activity control comparison

One isolated `bulk` Actions comparison on M2 `3a4f423d`, Go first then only Rust History with Go peers. Both workflows use two matching activities and an unrelated sibling, all waiting for attempt two. Assertions use IDs rather than iteration order. A conflicting type pause must return FailedPrecondition; a missing type must return NotFound. Compare public Describe and stored ActivityInfo after each rejection. Preserve one workflow there for Go takeover.

On the second workflow, reuse the seed request ID for the type pause. Require the seed and unrelated sibling to remain unchanged, then repeat and compare every stored activity. UnpauseAll with ResetAttempts must yield attempts 1,1,2 without touching the unrelated activity. ResetActivity.MatchAll must yield 1,1,1 and advance all three stamps once. Recheck both workflows after Go takeover. Seven normalized observations per side plus runner provenance and comparison artifacts.

This tests observable rollback, not which activity was visited first. Live started reset is excluded.

Run `52077689389`, job `161026779957` at `eff4e954`, stopped on the Go baseline with zero completed iterations. The first conflict returned the expected text, but SDK `5970934b` `internal/grpc_dialer.go:258` converts gRPC errors to Temporal service errors. API `870a9983c75f` exposes `Status()` rather than `GRPCStatus()` on FailedPrecondition and NotFound, so bare gRPC status inspection misclassified the rejection. No Rust comparison was established.

The corrective run uses `serviceerror.ToStatus` for both SDK calls. Require FailedPrecondition with exactly `activity is already paused` and NotFound with the pinned `consts.ErrActivityNotFound` message (not the missing task-token error). Preserve all rollback, replay, sibling, takeover and seven-record checks. Corrective Actions result pending.
