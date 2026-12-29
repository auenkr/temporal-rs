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

## Explicit Admin adapter, no server binding

At `65eddb093`, `apply_retention` accepts an injected Admin service after
a successful describe, resolves the proposal and issues one request per
eligible pass. The running scanner does not call it. All checks used
recording clients with synthetic data. No server registration, activation
guard, database or Admin endpoint was changed.

[Actions 52558747398](https://github.com/auenkr/temporal-rs/actions/runs/52558747398/job/162620040114)
passed the Go fake-clock boundary test, eight strict mock cases, the Rust
recording-client comparison and ten scanner unit tests. The overall job
failed at rustfmt on one test assertion. [Artifact 18158639989](https://github.com/auenkr/temporal-rs/actions/runs/52558747398/artifacts/18158639989)
contains the fixture protobufs. Only the assertion's layout changed in Rust
after that run. [Formatting 52559711229](https://github.com/auenkr/temporal-rs/actions/runs/52559711229/job/162623388128)
passed the same rustfmt command on both files at `d1184f45f`.

Both clients made no call at exactly 26 hours, then issued the same
namespace, workflow, run and archetype one nanosecond later. Replaying
the same expired snapshot issued the identical request again. The second
call returned NotFound and both passes succeeded. An unavailable Admin
also produced one call with no inline retry. Registry errors still
propagate before Admin. Rust additionally rejected a missing run ID
before dispatch to prevent resolving the current run.

Repeated request handling does not prove idempotent database effects.
The comparison covers neither a real Admin deletion nor the race between
reading state and issuing a request. Keep retention verification disabled
in the server.

## Seeded Admin cleanup and repeated delivery

[Actions 52562240383](https://github.com/auenkr/temporal-rs/actions/runs/52562240383/job/162632225089)
passed at `450e536aa`. The [manual fixture](../../.github/workflows/worker-history-retention-live.yml)
starts pinned Go services and disposable PostgreSQL 17.5 with the scanner
databases on loopback. The first run 52560645809 failed to compile the
fixture before seeding. DescribeNamespace uses WorkflowExecutionRetentionTtl.

The Go harness seeds a terminated run, a running successor sharing its
workflow ID and a later terminated control. It captures History database
state. The Rust client calls apply_retention with the fixture's verified
24-hour retention and a two-hour buffer. Only its clock advances. At
exactly 26 hours no request was sent. One nanosecond later the client
forwarded only the exact seeded run to Go Admin on 127.0.0.1:7233.
The second process used the same snapshot and exact target again.

| Check | Before | First call | Repeated call |
|---|---|---|---|
| Old run | 1/0/1/1/1 | 0/0/0/0/0 | 0/0/0/0/0 |
| Running successor | 1/1/1/1/1 | 1/1/1/1/1 | 1/1/1/1/1 |
| Recent closed control | 1/1/1/1/1 | 1/1/1/1/1 | 1/1/1/1/1 |

Columns within each cell cover execution, current execution, history tree,
history node presence and visibility. Both controls also retained equal
database mutable-state protobufs. History returned NotFound for the old
run after each call. The first Admin response had no warnings. The live
retry returned OK with exactly one warning, unlike the injected NotFound
in the recording test. The fixture checks the full warning including IDs.

> Unable to load mutable state. Skipping workflow history deletion.. Error: workflow execution not found for workflow ID "retention-b8386c14-fabe-49d8-82b0-57e5782dbad3" and run ID "01a2c29e-22a5-752f-8d0f-f0fe20a15aac"

This demonstrates unchanged durable results on a repeated explicit-run
request against Go Admin and History. It does not exercise a Rust server,
automatic polling, real-time retention expiry or concurrent cleanup.
No production registration or guard changed.

## Rust History with Go Admin

[Actions 52564040525](https://github.com/auenkr/temporal-rs/actions/runs/52564040525/job/162638492281)
passed at `2fe5eade1` against disposable PostgreSQL 17.5. The same
[manual fixture](../../.github/workflows/worker-history-retention-live.yml)
now accepts `history=rust` or `history=go`. This run selected Rust History
from startup. The executable, single-service command and sole listener on
127.0.0.1:7234 identified Rust PID 31575 before seeding and after both
calls. Go Matching 31559, Frontend 31576 and Worker 31577 stayed fixed.

The three SQL vectors matched the retained Go control 52562240383 above
at every step. The old run `ea2fa6f5-17dc-4c91-a779-fccb72d94556`
disappeared on the first call and stayed absent on replay. The running
successor `8dbe9f67-955c-49a7-b024-21f99ee47ff4` shared its workflow ID.
It and the recent closed control `094344f7-79c5-49a1-b973-7a8c11f2d5cb`
kept their original database mutable-state protobufs. The first response
had no warnings. Replay returned OK with the same exact warning template
and the seeded workflow and run IDs. Both reads of the deleted target
returned NotFound. No runtime change was needed.

This is a static substitution using the original clock and stale snapshot
controls. It does not exercise a running service replacement between
deletions, Rust Frontend or automatic scanner activation.
