# ECS adapter retries behind a single dispatch claim

The [external dispatch simulation](worker-controller-resize-external.md)
assumed one provider send per admitted operation. The [loopback probe](../../evals/worker/testdata/controller_ecs_loopback_test.go)
imports the pinned Go `compute_provider` directly. The fixture uses the
normal SDK configuration loader, endpoint overrides, dummy signing values
and a private Linux network namespace with only loopback. The process runs
as the runner user with an empty inherited environment and metadata disabled.
The test disables the validation role requirement only in its dynamic config.
No STS, real credentials or external AWS endpoint is involved.

## Contract

In `wci/workflow/compute_provider/aws.go`, `buildBaseAWSConfig` uses
`config.LoadDefaultConfig` with the region. `aws_ecs.go` constructs the
client via `ecs.NewFromConfig`. Its resize path sends cluster, service and
desired count, ignores the successful UpdateService output and returns a
classified error on failure. `ValidateConfig` checks for an active service
and can check role configuration. No operation-specific terminal result or
conditional target revision reaches the caller through these methods.

The fake service starts at seven. An absolute request for seven either stays
pending or executes immediately. In both cases the server closes the first
HTTP connection without sending a response. A retry gets a normal success.
The probe checks the actual request bodies, calls the adapter's validator
and independently reads the SDK's DescribeServices output before attempting
four. An explicit simulator drain then applies any held request. Only the
simulator sees that pending state. Equal starting and requested counts are
intentional so both outcomes have the same observable snapshot.

## Recovery boundary

The fixture uses an exclusive per-target file for one dispatch claim and
keeps it after an ambiguous error. This isolates the SDK behavior inside the
claim. The earlier PostgreSQL test covers durable coordination between
Workers. The opt-in attempt cap is scoped to the disposable process. It does
not cover Temporal retries, other writers, transport changes or manual
redispatch. Matching desired and running counts, ACTIVE status and a client
timeout cannot establish that a prior request can no longer execute.
Without authoritative completion or cancellation for all outstanding sends,
or a provider-enforced ordering primitive, leave the target blocked. This
can sacrifice availability indefinitely. The fake endpoint demonstrates a
possible ordering and makes no measurement of the real ECS service.

## Focused evidence

[Actions 53056675971](https://github.com/auenkr/temporal-rs/actions/runs/53056675971)
passed all four cases at `eea01da5f5099aa733220eff2bb9febd3c844038` from
`523910cb2`. Select `controller_lifecycle=ecs-loopback` in
`deployment-provider.yml`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53056675971/artifacts/18367163489)
contains `ecs.log`, `modules.txt` and runner formatting. Go server
`6f1263af4e13f70502187053004d4680d582e043` pinned auto-scaled-workers
`782664acf475`, SDK v1.43.4, config v1.32.16 and ECS v1.78.1.

| SDK policy | First send | Wire writes for first dispatch | New four | After drain |
| --- | --- | --- | --- | --- |
| Default | Delayed | 7, 7 | Accepted | 7 |
| Default | Applied | 7, 7 | Accepted | 4 |
| `AWS_MAX_ATTEMPTS=1` | Delayed | 7 | Blocked | 7 |
| `AWS_MAX_ATTEMPTS=1` | Applied | 7 | Blocked | 7 |

The SDK headers showed attempts one and two of a maximum three by default.
Both returned adapter success after the second send. Releasing the gate on
that success let the delayed first send overwrite four. The single-attempt
cases showed one of one, returned an error and kept the claim even after
the simulator drained. Every case reported ACTIVE and seven desired and
running. The adapter performed no read during the update. Reconciliation
using those snapshots cannot distinguish pending from completed execution.
