# Direct workflow termination

From `68ee3ba3`, Go `6f1263af4e13f70502187053004d4680d582e043`. The public
Frontend probe already checks details and duplicate NotFound. A direct call
in `replication_fork.go` is part of another fixture; neither supplies the
isolated direct paired evidence missing from audit `af0c30bb`. Reuse the
existing poll, history and replacement helpers without replication or changes
to import and deletion.

`terminateworkflow/api.go` resolves the current run for a first-run guard,
rejects a mismatched chain with `consts.ErrWorkflowExecutionNotFound`, then
checks the parent when requested. The Rust termination path used a different
message for the first guard. Align that message only. No child RPC changes.

Compare an unpolled task (explicit run) and a started task (matching chain
guard). Each first rejects wrong chain and wrong parent with exact gRPC
statuses. The started task must fail with FORCE_CLOSE_COMMAND before closure.
Check empty termination success, changed duplicate rejected as workflow
completed, persisted terminated status, next event ID, close time, actor,
reason and two payloads. Go reopens both after one takeover, rejects both
duplicates and must see identical terminal events. No multi-run chain or
successful parent-authorized child termination is claimed.

One Actions job, fresh database pairs, pinned all-Go vs Rust History with Go
peers. Artifact `history-terminate-direct` includes revision, JSON reports,
logs and fourteen ordered records per leg. Results pending; a failed baseline
leaves the Rust leg untested.
