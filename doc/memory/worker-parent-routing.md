# Planned parent-close replacement with a held History transfer

Base `9e418d0628fbe6a5cf7a56f656701f2847d60179` covers an already
[pending retry](worker-parent-sequential.md). This case moves the cutover
before the processor signal. Use the [Actions workflow](../../.github/workflows/worker-parent-sequential.yml)
on `t3/worker-parent-routing` for this mode. Go pin
`6f1263af4e13f70502187053004d4680d582e043`. Each pair uses fresh PostgreSQL
databases, a new local namespace, and a random application queue.

## Where the fence applies

1. The [controller](../../evals/cmd/evals/parent_sequential_test.go) verifies
   the first executable and completes a no-child processor canary. A real
   application parent then starts three children and exits. The threshold is
   one. [Go History](../../go/service/history/transfer_queue_active_task_executor.go#L2150)
   drops ABANDON and builds the two actionable entries. The application
   poller stops before the replacement.
2. The [runner overlay](../../evals/worker-readiness/parent_fixture.py) gates
   `SendParentClosePolicyRequest` before the SDK signal timeout starts.
   Only History receives the random loopback endpoint. Missing configuration,
   a failed connection or an expired context returns Unavailable. A denied
   request waits and checks again while the transfer context remains valid.
   There is no system namespace fallback. One slot makes the destination
   workflow ID deterministic. No live dispatch code or DLQ changes.
3. The [gate](../../evals/cmd/evals/parent_routing_test.go) matches the exact
   parent and run plus both distinct child IDs, runs, policies, namespace names
   and namespace UUIDs irrespective of batch order. Each blocked phase must
   observe a new matching request and Frontend NotFound for the processor ID.
   The controller waits for successful SIGTERM and Wait before starting the
   next process. It requires a distinct live PID, absence of the predecessor,
   both workflow completions and the activity completion on the successor's
   canary, and a fresh local namespace lookup before granting the route.
4. The real processor receives one History signal. The synthetic lost
   termination reply tests the retry after the new owner has acquired the
   queue. Child histories establish exactly one termination, one cancellation
   request and no effect on the abandoned child. The application poller is
   stopped, so cancellation is observable before application acknowledgement.

## Production dependencies

1. This is a single-controller Linux process fence for planned replacement.
   Production needs durable ownership epochs and enforcement at dispatch and
   consumption, including losing ownership between the check and the RPC,
   independent launchers, PID reuse, controller loss and partitions.
2. Go History uses a test-only gate and disposable namespace. Rust History
   and unmodified Go History still target the system namespace. Both need an
   authorized routing contract, bounded backpressure and recovery for a
   prolonged outage before production admission can change.
3. Keep the standard Rust local namespace and whole-batch checks. Remote
   forwarding, cross-namespace authorization, multi-slot scaling and mixed
   production traffic remain outside this comparison.

## Evidence from January 2, 2027

[Both jobs](https://github.com/auenkr/temporal-rs/actions/runs/53275663486)
passed at `db43e92d8f021e242f89bd5bba3403ddc8be0a4e`. The branch subsequently
applies the runner's pre-build formatting patch and this note.
The [initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/53273149434)
passed the SQL checks but failed artifact upload because of a colon in a
canary filename. The rerun uses portable filenames.

| Routing pair | Reaped predecessor then successor PID | Time |
| --- | --- | --- |
| Go to Go | 29566 then 29590 | 17.09 s |
| Go to Rust | 29927 then 29952 | 17.00 s |
| Rust to Go | 30267 then 30289 | 17.01 s |

The [routing evidence](https://github.com/auenkr/temporal-rs/actions/runs/53275663486/artifacts/18458332358)
contains matching 20-line traces. Each shows three holds (predecessor alive,
no successor, readiness unconfirmed), then release, 12 processor events,
two successor workflow tasks on port 7249 and successful activity attempt 2.
All three child outcomes matched the control. The [pending-activity evidence](https://github.com/auenkr/temporal-rs/actions/runs/53275663486/artifacts/18459100700)
repeats the earlier duplicate-signal comparison on the same revision. Both
jobs include the Go overlay, raw histories, logs and executable identities.
