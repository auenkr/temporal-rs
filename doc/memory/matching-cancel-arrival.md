# Worker shutdown during a forwarded task start

[Run 52531244831](https://github.com/auenkr/temporal-rs/actions/runs/52531244831/job/162524973624)
passed on 2026-12-29 at `4962ed0a02ff644b125a24390f47642399df912e`.
All eight arrival cases counted one cancellation and zero on retry.
All four workflow and four activity executions recovered on attempt two
and completed. Both mixed idle controls still counted two registrations
and zero on retry and replay for each worker. Matching formatting passed
and the library suite passed 532 tests with one ignored.
[Artifact 18150226077](https://github.com/auenkr/temporal-rs/actions/runs/52531244831/artifacts/18150226077)
retains the histories and logs for seven days. Only the temporary branch
trigger was removed from the tested workflow.

The [manual comparison](../../.github/workflows/matching-cancel-arrival.yml)
holds a real task after Go History records its start and before the
Matching root receives the result. It tests workflow and activity tasks
on Go/Go, Go/Rust, Rust/Go and Rust/Rust, root first. Other services are
Go `6f1263af4e13f70502187053004d4680d582e043`. One write partition
forces History to send to the root. Four read partitions allow the only
worker poll to enter through child 1 on a different Matching process.

## Evidence before the fix

[Run 52528929803](https://github.com/auenkr/temporal-rs/actions/runs/52528929803/job/162517047799)
failed at `a255f8f501a3ab4f2b6baf6f9ca5b31cce532ada`.
Both Go roots counted one outstanding poll at shutdown. Both Rust roots
counted two, for both task types. The peer implementation did not change
the result. Independently, the fixture omitted Identity from the completion
request. Go History materialized the transient workflow retry start with
an empty identity, failing that assertion on all four pairs. The corrected
fixture supplies the completing worker identity and checks the attempt
and event links. The [first artifact](https://github.com/auenkr/temporal-rs/actions/runs/52528929803/artifacts/18149455958)
retains the failure and public histories.

In [Go pollTask](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/matching/matching_engine.go#L3880-L3903)
the worker and poller registrations end when the partition poll returns.
The root has already selected a task when it calls History. Only the child
still has an outstanding poll. Rust kept both guards for the entire
dispatch loop. [Rust dispatch](../../rust/crates/temporal-matching/src/dispatch.rs)
now drops them after the partition poll and history update, before the
start RPC. A new iteration re-registers and checks the shutdown cache.

## Synchronization and recovery

The [History overlay](../../evals/scripts/matching-arrival-overlay.py)
only holds a successful start for an armed poll identity. The
[probe](../../evals/internal/scenarios/matching_cancel_arrival.go) checks
the exact workflow, run and scheduled event (2 for workflow or 5 for
activity) before calling shutdown. It requires the original poll to
return empty, releases History, checks both poller histories and retries
shutdown for zero. The first and replacement polls each have independent
identity and root forwarding counter checks.

The start-to-close timeout is six seconds. The activity has a one-second
retry interval and at most two attempts. A fresh worker must receive
attempt two for the original run and complete it with the expected result.
Workflow timeout and retry produce eight events. Activity retry produces
eleven because History persists the successful activity start on completion.
This covers the specified in-flight boundary on PostgreSQL, without a peer
outage, process death or a claim about every ordering of shutdown and delivery.

The [rejected-start follow-up](matching-cancel-reject.md) verifies that
the original poll can be canceled again when History rejects a closed run.
