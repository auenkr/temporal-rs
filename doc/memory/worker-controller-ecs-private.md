# Private Temporal activity delivery to the Rust loopback adapter
For scheduled Go and mixed replacements see the [follow-up matrix](worker-controller-ecs-mixed.md). The results below describe the initial Rust-only run.

The [Go driver](../../evals/worker/testdata/controller_ecs_private_test.go)
starts the pinned Go server's `temporaltest` cluster with ephemeral SQLite,
a fresh `temporaltest-*` namespace and a Go SDK workflow Worker on `ecs-driver`.
`EvalECS` schedules `UpdateWorkerSetSize` on `eval-ecs` with activity ID
`resize`, an eight-second start-to-close timeout, a 45-second schedule-to-close
limit and two attempts with a one-second initial interval. The private queue
name is fixed by the adapter. Isolation comes from the disposable server,
namespace and network namespace. No shared controller polls this queue.

The [Rust poller](../../rust/evals/ecs_private.rs) uses this repository's
`temporal_workflow::worker` runtime and `temporal_rpc` client. The test build includes
it in the test module for the opt-in `ecs-loopback-eval` build. SQLx reaches a
private PostgreSQL primary via a loopback bridge to its Unix socket. The
[cluster harness](../../evals/worker/testdata/resize_failover.sh) also starts a
synchronous standby. Both Workers use the same primary. This scenario replaces
the Worker only. See [promotion](worker-controller-ecs-claim-promotion.md) for
the separate database failover experiment.

The Go HTTP simulator queues the first write and closes the connection. The
test build injects exit 86 into the first Rust process's HTTP send error path,
before it can report failure to Temporal. Normally the adapter returns a
non-retryable unknown outcome. The crash leaves a started activity whose
timeout can trigger server retry. The replacement runs in a separate process
and directory. The harness checks the start event's attempt, identity and
prior failure, plus the stored operation's namespace, workflow, run, activity
and size. A new activity after the simulated delayed write drains must still
be blocked. There is no automatic release of an ambiguous claim.

The Go provider controls call the pinned provider directly with fake credentials
and loopback endpoints. They measure SDK retries within a single invocation.
Only the Rust adapter gets the scheduled crash and replacement test. This does
not exercise real AWS, the full controller workflow or a production credential
chain. Runtime requires Linux network namespaces, loopback, PostgreSQL server
and client tools, the compiled Go harness and the compiled Rust test binary.

## Focused evidence

[Actions 53060694167](https://github.com/auenkr/temporal-rs/actions/runs/53060694167)
passed at `b77f915ad745c1192610888790a2fa400ceff51d` from `185f05fa9` with
`controller_lifecycle=ecs-loopback` and `public_delete=false`. The
[artifact](https://github.com/auenkr/temporal-rs/actions/runs/53060694167/artifacts/18370130561)
contains `ecs.log`, `modules.txt` and the Go formatting applied before build.
The server pin was `6f1263af4e13f70502187053004d4680d582e043`, Go SDK v1.51.0,
provider `782664acf475`, AWS SDK v1.43.4, config v1.32.16 and ECS v1.78.1.

`TestPrivateECS` passed in 11.04 seconds. Process 25513 exited with code 86.
History showed `ecs-replacement` (process 25518) taking attempt two after a
server `TIMEOUT_TYPE_START_TO_CLOSE`. The retry and a different workflow both
failed with `dispatch blocked`. The exact owner and operation survived.
The wire showed `[7]`, independent `[4, 2]` and zero reads. Both independent
workflows succeeded on attempt one. The default Go provider sent `[7, 7]`
within the original call. Its delayed first request later overwrote four
with seven. The one-attempt control sent `[7]` and the harness file gate
blocked further writes. These controls distinguish transport retries from
Temporal activity retries.
