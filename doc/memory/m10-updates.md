# Completed update retries

Pinned Go `service/history/api/updateworkflow/api.go` checks closed runs before callback validation. On running runs `validateCallbacks` exempts completed IDs: the caller gets the original outcome synchronously, without attaching anything. Rust now consults the registry and stored completion event before rejecting unsupported callback attachment. New and pending callback registrations remain unimplemented.

The `update` eval calls History directly to isolate this rule from Frontend callback URL policy. It retries the first ID with a fresh request ID and callback after a second update and again after close. Expect the original result (2, not 4), run, ID and completed stage. Existing history counts check for duplicate execution.

`history_handoff` replaces History (candidate → Go → candidate → Go) to retry completed IDs on open runs. It checks a higher shard range, unchanged next event ID, no callback nodes, the original result and one acceptance/completion pair. The all-Go baseline exercises restart only. This does not test takeover between acceptance and completion. No callback is registered or delivered: Rust still rejects registration on new and pending updates, including adding another callback to a pending ID. The direct RPC does not check Frontend allowlists.
