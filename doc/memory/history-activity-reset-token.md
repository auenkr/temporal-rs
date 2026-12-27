# Paused reset and worker token reuse

The existing retry comparison rejects a real attempt-one token once attempt two is delivered. The admin reset fixture does not replay the original worker heartbeat after ResetActivity returns the attempt to one. The new isolated pair tests that combination, without editing or synthesizing either token.

Go `api/activity_util.go:IsActivityTaskNotFoundForToken` and Rust `engine/activity.rs:valid_attempt` check started state, attempt and version. On this local namespace, reuse of the same attempt after reset may allow the original token to write progress once the replacement starts. This is a source hypothesis, not a confirmed result. The stamp on queued work does not itself establish worker heartbeat rejection.

Require exact NotFound and unchanged activity before reset and while reset remains paused. After unpause, require distinct attempt-one delivery with preserved heartbeat. Write progress with the replacement then replay the original on the initial owner, Go takeover and restored owner. Compare the three normalized outcomes against all-Go: success must overwrite progress on the same start; NotFound must preserve the entire activity. Complete only with the replacement and recheck both tokens and final history under Go. No claims about old-token completion, cancellation or failure. Prepared only, no dispatch.
