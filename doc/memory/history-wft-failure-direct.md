# Direct History workflow task failure

Separate from activity branches, based on `68ee3ba3`. Existing
`frontend_history.go` sends a bad token and fails a task through Frontend,
then completes the retry. The Rust shard helper bypasses the gRPC handler.
Neither establishes direct wire errors and transient retry persistence.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` History handler returns
`consts.ErrDeserializingToken` on invalid protobuf. The Rust failure handler
used `invalid task token`; align only this decode error with Go's
`error deserializing task token`. No completion or lease changes.

`history_wft_failure` uses public polling for real worker tokens but direct
History failure calls. Require exact gRPC status protos for malformed token,
first-token replay, a retry token with only its attempt decremented, and retry
replay on Go takeover. Check the first failed event's links, identity, cause
and failure. With repeated-failure dropping disabled by default, attempt two
is transient: failing it schedules attempt three without another durable
failure. Verify the database next ID, pending attempt and scheduled/started
IDs alongside four durable events, including on Go reopen. No completion,
versioned worker, speculative task, or concurrent lease testing.

One scoped Actions job runs all-Go before Rust History with Go peers, fresh
database pairs, one Go restart per leg and ten ordered records per leg.
Artifact `history-wft-failure` includes SHA, JSON, logs and comparison.
Pending Actions evidence; baseline failure leaves the candidate untested.
