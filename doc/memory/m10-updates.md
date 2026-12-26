# Completed update retries

Pinned Go `service/history/api/updateworkflow/api.go` checks closed runs before callback validation. On running runs `validateCallbacks` exempts completed IDs: the caller gets the original outcome synchronously, without attaching anything. Rust now consults the registry and stored completion event before rejecting unsupported callback attachment. New and pending callback registrations remain unimplemented.

The `update` eval calls History directly to isolate this rule from Frontend callback URL policy. It retries the first ID with a fresh request ID and callback after a second update and again after close. Expect the original result (2, not 4), run, ID and completed stage. Existing history counts check for duplicate execution.

`history_handoff` replaces History (candidate → Go → candidate → Go) to retry completed IDs on open runs. It checks a higher shard range, unchanged next event ID, no callback nodes, the original result and one acceptance/completion pair. The all-Go baseline exercises restart only. No callback is registered or delivered: Rust still rejects registration on new and pending updates, including adding another callback to a pending ID. The direct RPC does not check Frontend allowlists.

## Accepted but unfinished updates

The same swaps now also carry a second workflow whose SDK update handler waits for a release signal. Before replacement, after replacement and after a same-ID retry with argument 99, polling must show ACCEPTED without an outcome, one acceptance and zero completions. Releasing the handler must return the original argument 2 through both handles and as the workflow result, with one acceptance and one completion. A closed-run retry then reads the stored outcome. The SDK worker stays up; this tests History ownership loss, not worker restart.

Actions 51905167928 passed the Go control but exposed a transient Frontend dial refusal immediately after a successful direct read from replacement Rust History. Only the first post-swap acceptance check retries that specific loopback dial failure, for at most ten seconds; missing updates, wrong stages and event mismatches fail immediately. Actions 51908260140 passed the pinned Go baseline and mixed-service matrix on 09d4389e. No Rust lifecycle discrepancy was demonstrated. Earlier completed-only runs: 51901688239 (`update`) and 51903274976 (`history_handoff`).
