# Go's functional tests against Rust services

`go/tests` starts all services in the test process (`tests/testcore/onebox.go`). The workflow
`functional.yml` runs these tests with some services in a Rust process instead, and once more
with all services in Go as the baseline. It reports the tests that fail only with Rust.

## How it works

- `evals/functional/onebox.patch` and `external.go.in` are applied to the `go` submodule in CI only.
  With `TEMPORAL_TEST_EXTERNAL_SERVICES=matching` each test cluster leaves out that service and
  starts `TEMPORAL_TEST_EXTERNAL_SERVER` for it. Without the variable nothing changes.
- The program is `rust/crates/temporal-server/examples/functional_host.rs`: the normal startup
  of the server (`startup::run_with`) with two things replaced (`startup::Overrides`):
  - Membership: the test cluster has static hosts and no ringpop, so the Rust process gets the
    list of addresses (`temporal_membership::StaticMonitor`).
  - Dynamic config: the tests change settings in the memory of their process. Each change goes to
    the Rust process as one line of JSON, and the change returns only once Rust answers `ok`.
- The database is PostgreSQL, because both processes need to share it. SQLite in memory cannot.
- To run Frontend or History this way, dispatch the workflow with `services=frontend` or
  `services=history` (names separated by commas) and add groups of tests to the matrix.
  The names are the same as in the server configuration. Not tried yet with these services.

## What cannot work with a service in another process

Do not count these as differences of the Rust service, and do not remove them from the report:

- Test hooks that act inside the service (`common/testing/testhooks`). In Matching:
  `MatchingTaskHookFactory`,
  `MatchingDeploymentRegisterErrorBackoff`, `MatchingForwardTaskDelay`,
  `MatchingSingleSessionAssignmentError`. The hooks `MatchingLBForce*Partition` act in the
  client and still work if the client is in Go.
- Metrics and logs of that service that a test captures.
- Clusters with TLS or token authorization: `external.go.in` returns an error for them.

A run with Go's own server binary as the external program would show exactly these tests. It needs
a Go twin of `functional_host`, which does not exist yet.

## Results

To recompare artifacts before their seven-day expiry, dispatch with both `go_run` and
`rust_run`. The PostgreSQL table counts log lines, including the external server logs.
A single rejected connection can produce several lines. Ordinary RPC connection refusals
during startup do not indicate PostgreSQL pool exhaustion.

Run 51571764011 left one PinnedCaN failure. The rollback helper expected b_1 but read b_2
at versioning_test_env.go:671. Its Go hook permits a stale routing revision only for the
test namespace. The functional workflow applies rust/functional-hooks.patch to the runner
checkout so Matching observes a namespace marker for the lifetime of that hook. Normal
server builds never read markers. The hook does not bypass the version data revision check.

The comparison in 51577635507 replayed Rust 51571764011 against Go 51550613704.
All seven groups (deployment, nexus, priority, session, task-queue, versioning and
versioning-old) had zero PostgreSQL connection-limit log lines on both sides.
There were 72 Rust-only failures, 3 Go-only failures, no shared failures and no
differences in skips or missing tests. The previous comparison 51556564885 had
105 Rust-only failures. Keep the failures visible even when tests depend on
in-process observations. For example, TestTaskValidatorBacklog requires both
the right loaded count and a Go capture of Matching's DroppedTasksCounter.
The five cases with invalid tasks time out on this combined condition, so this
assertion alone cannot tell us whether Matching removed those tasks.
