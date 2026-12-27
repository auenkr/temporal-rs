# Live SDK reset candidate

Isolated `live_reset` on `189724ac` (M2 `3a4f423d` plus audit). Go runs first, then Rust History with Go peers. Submitted once via notes-only push from `f0f37bdd1845dce55b57812856a1f6c3e4d7ac2b`, independently of SDK cause run `52078726122`. The following are expected assertions, not results.

Use normal SDK workflow execution, activity dispatch and retry, not hand-built task tokens or workflow commands. The handler exposes a copy of its real token and waits. Public WorkflowService heartbeat calls deliberately expose response bits that SDK RecordHeartbeat does not return. Check ordinary progress, then pause-only progress, then reset with KeepPaused and ResetHeartbeat while still started. Require the same start request, event and time, retained progress, attempt one and deferred flags. These calls do not test automatic SDK cancellation in response to a heartbeat.

* Original attempt one: token and by-ID heartbeats must report paused and reset without cancellation. Release the handler to return normally; require the workflow result `worker` without redelivery.
* Original attempt two: an SDK handler failure generated the retry. Reset rewinds the stored attempt, so the old token must return NotFound on heartbeat and completion without writing. By-ID heartbeat must still expose both flags and update progress. The handler exits via ErrResultPending; complete by ID and require workflow result `by-ID`.

Complete one pair on the original owner. Hold a second pair across one Go takeover, check progress before any new heartbeat, then repeat token and by-ID probes before completion. Require actual handler counts, a single recorded activity start and completion per workflow, and ten normalized records per leg. See Go `service/history/api/activity_util.go` for the attempt check and `service/frontend/workflow_handler.go` for the public flag forwarding.

## Go baseline fixture failure

Run `52079551179`, job `161032795128`, artifact `17964292669` at `13db4167`: the reported first original-owner heartbeat passed for attempt one; the next token returned the pinned task-not-found message. The Go-first runner stopped before takeover and Rust comparison. This is not evidence of a Rust difference.

SDK `5970934b` `internal/grpc_dialer.go:258` converts the RPC error to a typed service error. API `870a9983c75f` `serviceerror/not_found.go` exposes Status, not GRPCStatus; bare gRPC status.Code therefore misclassifies this rejection. Use serviceerror.ToStatus for both token operations and require NotFound plus the exact pinned activity-task message. Still require unchanged stored state after each rejection, positive by-ID controls, successful workflow completion and ten records per implementation. One isolated corrective run submitted; outcomes pending.
