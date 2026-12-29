# History scanner retention preview

[Actions 52557514652](https://github.com/auenkr/temporal-rs/actions/runs/52557514652/job/162615781798)
passed on `3cb7978e3` based on `4c4ff3482`.
[Artifact 18158184868](https://github.com/auenkr/temporal-rs/actions/runs/52557514652/artifacts/18158184868)
retains the synthetic protobufs for seven days. The [manual comparison](../../.github/workflows/worker-history-retention.yml)
ran eight pinned Go cases, the Rust comparison, ten scanner unit tests and
Rust formatting in one job.

## Two distinct cleanup decisions

Go `6f1263af4` in `service/worker/scanner/history/scavenger.go` first
describes mutable state. A missing execution or namespace at this point
can lead to orphan branch cleanup. A successful describe with retention
verification enabled instead examines the database state. Here a missing
namespace during registry lookup suppresses the Admin request. Other
registry errors propagate. An Admin error is logged and ignored by Go.

The existing Rust binding discarded the successful response.
`PersistentBranches::describe_state` now exposes it for read-only use.
`retention_proposal` accepts the response, clock, buffer and a namespace
resolver. It returns an optional Admin request without sending it.
The server still requires disabled retention verification. No production
poller, registry wiring or delete permission was added.

## Disposable comparison

The Go fixture invokes the original handleTask with strict History,
namespace, storage and Admin mocks. Rust consumes the same responses
and checks complete request protobufs including namespace name,
workflow ID, run ID and workflow archetype. With retention 24 hours
and buffer two hours, the results were:

* Running, cache-only and 25-hour-old states produced no request.
  The cache deliberately contained an expired completion.
* Expired at 27 hours, missing update time and the simulated Admin
  failure produced three matching proposals. Go treats a missing time
  as year one. The executions scanner separately treats it as an error.
* Namespace removal produced no request. Registry failure propagated.
* Rust additionally checked exactly 26 hours and one nanosecond later.
  Only the latter qualified.

Malformed completed state without execution info fails closed in Rust.
The comparison does not cover that input, live retention races, an actual
Admin mutation or automatic cleanup. The proposal is a review aid only.
