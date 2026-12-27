# SDK checkpoint handoff after paused reset

Positive control alongside the original-token replay in 52073822290. The replay showed a delayed heartbeat could overwrite a replacement checkpoint, but did not check a later retry's input after orderly worker shutdown. Existing heartbeat retention probes use explicit RPC payloads rather than SDK activity handlers.

Two separate activity-only SDK workers use `activity.RecordHeartbeat`. Observe each write in database mutable state before pausing and allowing the handler to return a retryable error. Require a paused, unstarted attempt two and wait for `worker.Stop()` to return before continuing. No token replay, direct heartbeat writes, or injected last-heartbeat failure details.

Reset with pause retained and no heartbeat reset. The replacement must receive `original` via SDK heartbeat details as attempt one before writing `replacement`. After that worker stops, swap History to Go, check the paused checkpoint again, unpause without reset and require a third SDK worker's completed result to decode to `2:replacement`. The explicit second pause holds the retry through takeover. The all-Go and Rust History legs compare four invariant observations. Both final reads are under Go, not a claim about a Rust-owned final retry or concurrent shutdown safety.

Submitted once from `d18c2584310fda3401508ff48d4a5654b821b1f7` on `233a1174`. The two `stopped=` records are printed by the caller only after the writer helper returns through its deferred SDK Stop call. The last record follows decoding the stored activity completion result, not just a mutable-state read. Actions results pending on both legs.

## Explicit clearing control

Retention run `52075747348` was queued when this separate control was prepared. The prior pause/heartbeat comparison cleared on UnpauseActivity via RPC, not on ResetActivity followed by ordinary SDK workers. The isolated `sdk_checkpoint_clear` pair changes ResetActivity.ResetHeartbeat to true while keeping KeepPaused true. Both unpause requests still use false. No second retention run is scheduled.

Go `workflow/activity.go` and Rust `workflow/activity.rs` defer clearing until retry regeneration. Require the original checkpoint and pending reset flags while paused; require no details, timestamp or reset flags after rescheduling and before starting the replacement. An SDK handler must report HasHeartbeatDetails false, not merely decode an empty string. Then write a new checkpoint, stop the worker, and verify that the new progress survives Go takeover and reaches the retry as `2:replacement`. Five normalized observations per side.

Submitted the clearing pair independently from `4510c9da84543bfee2e5fe4dfc8d2aad415ecfab` via a notes-only push. Both clearing outcomes remain pending.
