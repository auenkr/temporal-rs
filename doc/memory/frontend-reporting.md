# Frontend reporting comparison

Base `e4a77e11c`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Run `frontend-reporting.yml` on Actions. From `evals/`, use
`EVALS_SCENARIO=frontend_reporting`, `DYNAMIC_CONFIG=config/frontend-reporting.yaml`
and one iteration per fresh PostgreSQL pair. The fixture creates the fixed
namespace `reporting-enabled` for legacy versioning APIs; the ordinary
eval namespace keeps the disabled defaults. Only FRONTEND_IMPL changes.

Actions 51992291668 exposed a public status mismatch before the assignment
assertion failed on both sides. GetWorkerTaskReachability checks the data
API switch, but Go returns the v0.2 rules PermissionDenied error when it
is off. Rust returned the v0.1 sets error. Keep the data switch; change
only the denial for this RPC. Build compatibility still returns v0.1.
An unconditional assignment comes back with an explicit 100 percent ramp.
Compare the normalized update with the read and verify token advancement.

Actions 51993101279 passed both scenarios but exposed a whitespace-only
difference in the invalid timestamp diagnostic: Go used a nonbreaking
space after `proto:` and doubled the separator between fields. Normalize
whitespace only in that diagnostic, retaining status code and details.

Actions 51993721019 at `23212728c17ad7588570281d5c64d758be3cdccd` passed
both scenarios, the report and unique RPC/status diffs, formatting and
four Rust reachability tests. The harness-only overlay from `599b071fb`
checks the peer at 127.0.0.1:7233. The `frontend-reporting` artifact has
`go` and `rust` calls and before/after listener proofs, plus `baseline`
and `rust_frontend` reports and logs.

Coverage includes populated deployment/version creation, describe and list,
invalid ramps, legacy build sets and reachability, assignment rules, a
paused hourly schedule with three fixed matching times, invalid patches,
worker heartbeat, filtered count, two one-worker pages, malformed tokens
and missing workers. Compare stable protobuf projections and status protos,
not generated times or conflict token bytes across independent databases.
This is not an active schedule execution or deployment traffic rollout test.
