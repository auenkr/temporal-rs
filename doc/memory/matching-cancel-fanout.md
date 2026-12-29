# Matching shutdown with partial remote cancellation

[Actions 52520431808](https://github.com/auenkr/temporal-rs/actions/runs/52520431808/job/162488211656)
passed on 2026-12-29 at `b9adbc43ec4076e8b8c51e3f36eec4a6ae011023`,
based on `a53f9a826`. Both queue types on both roots returned OK with
one cancellation while the peer poll remained active, one on retry and
zero on replay. The unaffected worker then returned two. Go grouped
children 1 and 3 for both types. Rust grouped 1 and 2 for workflow and
1 and 3 for activity, consistent with the two resolvers for each random
queue. No runtime divergence was observed in these four cases.
[Artifact 18145256336](https://github.com/auenkr/temporal-rs/actions/runs/52520431808/artifacts/18145256336)
retains the four rejected requests and logs for seven days. The temporary
branch trigger was removed after this run.

The [Matching audit](matching-parity.md) leaves partial failure of
CancelOutstandingWorkerPolls open. [Later checks](matching-polls.md)
exercise local partition cancellation and eviction, where the peer goes
away. They do not establish what a healthy root reports when the remote
host is still serving polls but rejects one grouped request. A shutdown
caller can receive OK while some polls are still eligible for delivery.

The [manual workflow](../../.github/workflows/matching-cancel-fanout.yml)
uses PostgreSQL and two Matching processes. Only the primary changes.
Frontend, History, Worker and the second Matching process use pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. A Go build overlay checks
the peer port and an armed worker key. It records the leaf request and
returns InvalidArgument before the peer engine handles it. Neither root
has an active fault. Setting matching.forwarderMaxOutstandingPolls to
zero isolates cancellation from duplicate registrations via forwarded polls.

For workflow and activity queues the [scenario](../../evals/internal/scenarios/matching_cancel_fanout.go)
requires both resolvers to agree on all four partition owners. The primary
owns the root and the peer owns child 1 plus at least one other child.
Each of two workers holds one poll on each host. The intercepted request
must match the entire expected protobuf including routing partition,
ordered group, namespace, worker key and identity. The retry runs after
the fault is disarmed. Poll responses must be empty successes, and the
matching poller histories must clear. The other worker must still have
two pending calls before its own shutdown.

Scope is direct Matching RPCs with a nonretryable peer rejection. This
does not cover connection loss, a reply lost after applying the request,
dynamic rescaling, or the public SDK's decision to retry shutdown.
