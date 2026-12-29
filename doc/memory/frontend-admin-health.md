# AdminService multi-host health decisions

## Why this gap

The [Frontend inventory](frontend-trace.md) accounts for 52 Admin RPCs
across different topologies. Remote Admin covered 49 successful methods
and the [pinned rejection](frontend-go-limited.md) of ResendReplicationTasks.
Bootstrap separately exercised the two remote cluster mutations. The
highest priority here is an operator decision that can be wrong even
when the RPC succeeds. The [live Admin fixture](../../evals/cmd/evals/admin_parity.go#L21-L34)
checked one serving History host. It could not establish the state of a
degraded multi-host service, including a failure exactly at threshold.

## Paired handler method

The [manual workflow](../../.github/workflows/admin-health.yml) runs the
[Go Admin handler](../../evals/admin-health/paired.go.txt) with its real
health checker and controlled membership and host replies. Each response
is checked against expected aggregate states, then saved as protobuf.
The [Rust Admin handler test](../../rust/evals/admin-health/paired.rs)
uses the same host cases and decodes each Go response. It logs the
original host sequences and saves the Rust protobuf before sorting only
the host lists by address. The full decoded messages must then agree,
including service state, unenforced state, host details, checks, flags,
messages and the no-membership diagnostic.

The [Go checker](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/frontend/health_check.go#L70-L190)
collects concurrent checks in result-channel order. The [Rust checker](../../rust/crates/temporal-frontend/src/admin_handler/checks.rs#L79-L160)
uses join_all and retains membership order. Both probes delay the first
member by 80 ms. This is a controlled ordering test, not a latency
benchmark. The threshold is 0.5, explicit in Go and the default in Rust.
The four-host cases use serving, enforced failure, unenforced-only
failure and unreachable peers. Unreachable peers supply the same error
text to both handlers.

## Results

[Actions job 162587046420](https://github.com/auenkr/temporal-rs/actions/runs/52549277815/job/162587046420)
passed at `bf09a374d7ca7a4ff802bf5d83a93a88b69b5b41`.
[Artifact 18157825457](https://github.com/auenkr/temporal-rs/actions/runs/52549277815/artifacts/18157825457)
contains both logs and 24 protobufs, retained seven days with SHA-256
`c55c8cd865a5c80e9e839efd6e530fc31c8c2c160d8682fb6d21011b51c47179`.

All 12 cases agreed after matching hosts by address. Empty membership
returned NotServing for both states. A single enforced failure or
unreachable peer out of four kept both states Serving. At two failures
both states became NotServing. Two or three unenforced-only failures,
or one unenforced-only failure paired with one enforced or unreachable
host, affected only unenforced_state. All error check details matched.

Order differed in all 11 nonempty responses. The delayed member appeared
last on Go and first on Rust. This is visible in the repeated field.
Match hosts by address, since Go completion order can change across
requests. No runtime change was made. This verifies handler payloads
with synthetic membership, not actual host discovery or network outages.
On `067f7bda5` take `54dbb0cf3` and this note only.
