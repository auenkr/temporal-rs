# Opt-in Worker supervisor integration candidate

Base `8be8b927ba229a628770e78a851cace3889e92a4` on main. The runtime changes
are confined to `temporal-worker` and two additional dependency references in
`Cargo.lock`. No default registration, server configuration, shared queue,
production endpoint or background takeover is introduced.

## Integration boundary

* `ecs-loopback-eval` enables the [activity adapter](../../rust/crates/temporal-worker/src/deployment/ecs_loopback.rs)
  and [admission session](../../rust/crates/temporal-worker/src/deployment/ecs_loopback/supervisor.rs).
  The adapter uses optional reqwest 0.13 without defaults, no proxy, redirects
  or HTTP retries, and optional SQLx 0.8.6 with Tokio and PostgreSQL. Both
  destinations must be loopback. The activity accepts only the fixed fixture
  queue, workflow, region, cluster and service names. It sends unsigned HTTP.
* `Session::open` uses one database connection and initializes the receipt
  journal. The caller must provision the admission singleton and claim table
  as in the [fixture](../../evals/worker/testdata/controller_ecs_supervisor_test.go).
  `Session::apply` handles acquire, check, child reservation, PID registration,
  confirmed stop, release and explicit recovery. Discard a failed session.
  A release receipt records history only. It grants no permission to spawn.
* The [process driver](../../rust/evals/ecs_supervisor.rs), [private poller](../../rust/evals/ecs_private.rs),
  pinned legacy source and crash hooks compile only into tests. The driver
  controls quiescence, OS child confirmation and recovery authorization.
  The admission API trusts the caller to satisfy these conditions. No daemon
  is installed. The [journal](worker-controller-ecs-journal.md), [upgrade](worker-controller-ecs-upgrade.md),
  [startup](worker-controller-ecs-startup.md) and [shutdown](worker-controller-ecs-shutdown.md)
  notes describe separate historical experiments and their original commits.

## Focused reproduction

Dispatch `deployment-provider.yml` with `controller_lifecycle=ecs-loopback`
and `public_delete=false`. The Linux runner needs network namespaces, pidfds,
subreaper support, PostgreSQL server and client tools, Go at the submodule's
specified version and the pinned Rust toolchain. The job builds before entering
a loopback-only network namespace, drops privileges, clears the inherited
environment and uses fixture signing values for the pinned Go SDK. The Go
server is `6f1263af4e13f70502187053004d4680d582e043` with ephemeral SQLite.
PostgreSQL stores claims and admission separately from Temporal. Trust auth
and disabled TLS apply only to the isolated test. No cloud account is needed.

## Stock Go limits

[Stock Go](worker-controller-ecs-mixed.md) neither checks the journal nor
honors claims. It can retry inside the SDK, accept redelivery, and keep
working after supervisor death. A [clean transition](worker-controller-ecs-cutover.md)
requires confirmed completion, quiesced scheduling and positive process
shutdown evidence. A [participating wrapper](worker-controller-ecs-wrapped.md)
with a single transport attempt is required for the tested mixed crash case.
No claim covers a historical untracked send. Unknown writes can block forever.
Local process evidence and controlled PostgreSQL promotion do not establish
cross-host fencing, automatic election or live AWS compatibility.

## Candidate verification

[Actions 53074201683](https://github.com/auenkr/temporal-rs/actions/runs/53074201683)
passed on `c1ba19d5e1f161673999dbc1b7e1b2a0657e2442`. The
[artifact](https://github.com/auenkr/temporal-rs/actions/runs/53074201683/artifacts/18374329034)
contains an empty formatting patch, pinned modules and the isolated test log.
The job checked Worker formatting and ran locked all-target Clippy with
`-D warnings` for default features and again with `ecs-loopback-eval`.
The direct Go and Rust controls, PostgreSQL contention, controlled promotion,
11 planned cutover cases and 9 scheduled handovers passed. This includes
negative controls that reproduce duplicate writes with stock Go. The earlier
[formatting run](https://github.com/auenkr/temporal-rs/actions/runs/53073028744)
supplied the initial rustfmt patch. No full CI or live AWS run was requested.
