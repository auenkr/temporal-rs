# Shared ECS claims across wrapped Go and Rust Workers

The [eval wrapper](../../evals/worker/testdata/controller_ecs_claim_test.go)
sits outside the pinned Go provider. Only `go-wrapped-*` pollers receive the
claim address and use this wrapper. The harness sets `AWS_MAX_ATTEMPTS=1`
before provider construction. The wrapper requires that setting, a loopback
store and the fixture region, cluster and service. Stock Go cases continue
to call the provider directly without access to the claim store.

Go uses pgx against the same primary as Rust SQLx. The autocommitted insert
uses the same unique target `us-east-1/fixture/<service>`, random owner UUID
and JSON array of namespace, workflow ID, run ID, activity ID and size. Only
one inserted row permits dispatch. Conflict and storage failure stop before
HTTP. A provider error leaves the claim in place. On provider success the
wrapper deletes exactly one row matching target and owner. Each database
operation has a three-second bound. The wrapper relies on the pinned Go
provider's success result and does not independently validate response fields.

The [private driver](../../evals/worker/testdata/controller_ecs_private_test.go)
uses real Temporal scheduling and the [mixed handover](worker-controller-ecs-mixed.md)
fault model. The first Worker exits after the simulator drops the reply and
before reporting failure. Temporal times out the activity. Its retry and new
conflicts before and after draining the original must be blocked. Independent
writes exercise successful claim release and reacquisition on the same target.

This protects unresolved calls only when every writer participates and each
send uses a single transport attempt. It cannot account for earlier stock Go
requests. It does not provide permanent deduplication after successful release,
resolve ambiguous operations, or prove live AWS behavior. Keep shared polling
disabled. The test uses a private server, disposable PostgreSQL, loopback HTTP
and fixture credentials.

## Focused evidence

[Actions 53062875737](https://github.com/auenkr/temporal-rs/actions/runs/53062875737)
passed at `ffcbfeaf44a699e7a9d55a3065d600e9d3c5e23a` from `fb70b9769`.
Use `deployment-provider.yml` with `controller_lifecycle=ecs-loopback` and
`public_delete=false`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53062875737/artifacts/18371380237)
contains `ecs.log`, module versions and the runner's pre-build formatting.

All nine private cases passed in 101.59 seconds. Wrapped Go → Rust, Rust →
wrapped Go and wrapped Go → wrapped Go each recorded exactly `[7]` on the
original target, `[4, 2]` on the independent service and zero reads. History
identified the replacement on attempt two after a server start-to-close
timeout. The original owner and operation remained unchanged through the
retry and both conflicting activities. Stock Rust → Go still sent `[7, 7, 4]`
with a Rust claim present. Single-attempt stock Go → Rust also sent `[7, 7, 4]`.
The shared wrapper is essential in this experiment.
