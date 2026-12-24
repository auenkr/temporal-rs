# Official Rust SDK application interop

The upstream repository temporalio/sdk-core redirects to
[temporalio/sdk-rust](https://github.com/temporalio/sdk-rust/tree/v1.4.0).
The application follows the public client, workflow macros, worker and replay APIs at tag
`v1.4.0` (7b3b3f47bfa49240a5bb07ed328ab277860ad3f6). The worker's optional `sdk`
feature uses the crates.io releases of temporalio-client, temporalio-sdk, temporalio-common,
temporalio-macros and temporalio-workflow 1.4.0 with temporalio-sdk-core and temporalio-protos
0.13.0. Cargo.lock records registry checksums. The workflow macros expand references to
temporalio-workflow, so the application needs a direct dependency on that existing locked crate.

Dispatch Evals with scenario `official_sdk`. The harness builds one Rust executable and runs it
against the usual 127.0.0.1:7233 address on separate databases. Only Frontend changes between
the Go baseline and Rust candidate. The Go harness supplies a namespace and unique workflow ID.
The application runs its own SDK worker on a unique task queue. It requires a nonempty run ID,
a duplicate start error with the same ID, a missing query mapped to NotFound, a query returning
3 after delivery, a final result of 7 after the next signal, and successful SDK replay of the
fetched history. The live worker must shut down cleanly. This focused comparison does not cover
TLS, cloud authentication, activities, updates, or histories produced by a different SDK.

## Transport boundaries

* Application code belongs on the official client. The dedicated probe uses no generated RPC
  client. Existing Worker batch, reservation, SDK bootstrap and drainage paths are coordinated
  separately with the Worker owner.
* temporal-client implements the server's routed client factory. Its interop tests deliberately
  call namespace and workflow operations through that factory. Replacing it would remove the
  implementation under test. Internal Admin, History, Matching and replication calls stay there.
* temporal-workflow/src/worker/rpc.rs accepts the server's local Frontend connection from
  temporal-server/src/services/worker.rs. It implements Go-compatible system worker polling,
  deadlines, retries and history paging. Switching those semantics requires system workflow
  replay coverage. No service listener, address, or server routing changed for this comparison.

## Actions evidence

[Focused run 51662461112](https://github.com/auenkr/temporal-rs/actions/runs/51662461112)
on `3d10e1f8` and [combined Frontend run 51662621709](https://github.com/auenkr/temporal-rs/actions/runs/51662621709)
on `546f64a3` each passed one iteration per Frontend. All four executions reported the
duplicate run ID match, NotFound, query 3, result 7 and successful replay. No endpoint or
error translation adjustment was needed. These are correctness checks only.

[CI 51662369045](https://github.com/auenkr/temporal-rs/actions/runs/51662369045)
passed the check job and standard eight-way matrix on `3d10e1f8`. The optional application
runs in the focused workflow only.
