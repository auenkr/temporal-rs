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

## Successful peer cancellation with a lost reply

The [separate manual workflow](../../.github/workflows/matching-cancel-reply.yml)
uses the same topology and worker controls. The Go peer invokes the real
partition handler, saves the request and successful response, then replaces
only its first response with Unavailable. Every later call returns its
actual result. Each recorded request must match the expected grouped
protobuf. The first must cancel one poll and every later one must cancel
zero. Both target polls must finish successfully with empty responses
and their identities must disappear before the explicit retry.

[Actions 52522193553](https://github.com/auenkr/temporal-rs/actions/runs/52522193553/job/162494162599)
passed at `6e39db5bf0c2538b90f5e2be68671a886dcd68d2` on 2026-12-29.
Go and Rust roots each made one automatic retry for workflow and activity
queues. In each of the four cases the peer applied counts 1, 0 during the
initial root call, then 0 on explicit retry and 0 on replay. The caller
observed OK with counts **1, 0, 0** even though the initial call ended
both polls. The other worker retained both polls and canceled two on
its own shutdown. No runtime difference was observed.

[Artifact 18145912156](https://github.com/auenkr/temporal-rs/actions/runs/52522193553/artifacts/18145912156)
retains the numbered request and response protobufs and logs for seven
days. Zero-count responses serialize as empty protobufs. The temporary
push trigger was removed. The test records automatic retry multiplicity
and checks explicit retry and replay independently.

This models loss of the successful response at the RPC boundary. Physical
connection loss, dynamic rescaling, forwarded polls and SDK shutdown retry
policy remain outside these direct Matching checks.
