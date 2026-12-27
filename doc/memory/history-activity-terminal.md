# Direct activity failure and cancellation by ID

Stacked on `e231246034b62622dc81a483d11d4c3ea3bac3c4` to reuse the paired
runner and activity scheduling helper. `history_activity_terminal` is a
separate scenario from the heartbeat checks. Both sides use the pinned Go
Frontend, Matching and Worker, with a Go restart versus Rust-to-Go takeover.

The existing `frontend_activity` covers public calls, premature cancellation
and terminal counts. This fixture sends Go-serialized by-ID tokens with no
run ID to History. Compare the full gRPC status protobuf to Go service errors,
including details. Premature cancellation is InvalidArgument. After a terminal
write the by-ID lookup and old poll token produce distinct NotFound errors.
Try both the same and the opposite terminal RPC on each token before and
after takeover, while the workflow itself is still running.

Check the persisted activity map is empty, the sole terminal event has the
expected attributes (including payloads, retry state or cancel-request link),
and one workflow task follows. Both runs use started activities and a terminal
non-retryable failure, not retry exhaustion or standalone activities. These
are fixture expectations pending Actions results, not a parity claim.
