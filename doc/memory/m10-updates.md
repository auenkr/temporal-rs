# Completed update retries

Pinned Go `service/history/api/updateworkflow/api.go` checks closed runs before callback validation. On running runs `validateCallbacks` exempts completed IDs: the caller gets the original outcome synchronously, without attaching anything. Rust now consults the registry and stored completion event before rejecting unsupported callback attachment. New and pending callback registrations remain unimplemented.

The `update` eval calls History directly to isolate this rule from Frontend callback URL policy. It retries the first ID with a fresh request ID and callback after a second update and again after close. Expect the original result (2, not 4), run, ID and completed stage. Existing history counts check for duplicate execution. This is a Go/Rust differential check, not a mid-run ownership swap or callback delivery test.
