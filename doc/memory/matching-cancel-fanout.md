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

## Rust recipient with live polls on two children

[Actions 52524303639](https://github.com/auenkr/temporal-rs/actions/runs/52524303639/job/162501340140)
passed at `337f6e81b7aff75ee26f751500dd55b2add0073a` on 2026-12-29.
Go → Rust and Rust → Rust both exercised children 1 and 2 for workflow
and activity queues. Each of the four cases returned **3, 0, 0** for
shutdown, retry and replay. Both late polls returned empty and the
unrelated worker retained both polls until its shutdown returned two,
matching the healthy Go-peer control. No runtime change was needed.
[Artifact 18146581365](https://github.com/auenkr/temporal-rs/actions/runs/52524303639/artifacts/18146581365)
retains the process, routing and scenario logs for seven days. The
temporary branch trigger was removed after verification.

The [manual Rust peer workflow](../../.github/workflows/matching-cancel-rust-peer.yml)
builds both servers without overlays and changes only the Matching root
between arms. Frontend, History and Worker stay on pinned Go. Both
resolvers must agree on the four owners before the [probe](../../evals/internal/scenarios/matching_cancel_recipient.go)
opens polls on the root and two different children owned by the Rust peer.
Only the root receives the shutdown request from the probe.

The distinction between clearing calls and clearing history matters.
The Rust recipient cancels by worker key across the host, but removes
the identity from the history of each listed partition. A count alone
could miss an omitted partition. The probe checks all three histories
and requires empty successful poll replies. After retry and replay,
both remote children must return empty within two seconds for a new
poll from the same worker key with a fresh poller ID.

The retained Go-peer runs above used one root and one child poll for
the healthy worker. This case repeats that control unchanged. The
three-poll target extends coverage beyond that baseline. No wire
interceptor counts physical RPCs here. The evidence concerns observable
shutdown behavior with forwarding disabled and no peer fault.

## Default poll forwarding across real hosts

[Actions 52526123051](https://github.com/auenkr/temporal-rs/actions/runs/52526123051/job/162507525833)
passed at `fa0410aef33b29fca7174b875f1ee5c34ed3ad65` on 2026-12-29.
The [manual workflow](../../.github/workflows/matching-cancel-forward.yml)
uses unmodified servers and the default forwarding configuration. Labels
give the root first and the child host second. Go/Go, Go/Rust, Rust/Go
and Rust/Rust each passed workflow and activity shutdown. Other services
stayed on pinned Go. The temporary push trigger was removed after verification.

The [probe](../../evals/internal/scenarios/matching_cancel_forward.go)
submits exactly one poll per worker to distinct children on the peer.
Neither worker polls the root directly. Before shutdown each unique
identity must appear on both its child and the root. The primary's
`forwarded_per_tl` counter must advance from 1 to 2 on the same namespace,
queue, operation, task type and partition 0. All 16 registrations were
observed. The mixed Rust-root/Go-peer workflow case used children 1 and
3, while the reverse used 1 and 2.

One original poll yielded **two cancellations** across both hosts in
every case. Retry and replay returned zero. The second worker stayed
pending through the first shutdown and independently returned 2/0/0.
All original calls returned empty OK, both histories cleared and all
16 late polls returned empty within two seconds. No runtime divergence
was observed. These counts describe registered calls on this two-host
path. They do not measure unique workers. This run does not combine
forwarding with peer faults or simultaneous task delivery.
[Artifact 18147431508](https://github.com/auenkr/temporal-rs/actions/runs/52526123051/artifacts/18147431508)
retains the logs, counters and process evidence for seven days.

The [concurrent arrival probe](matching-cancel-arrival.md) covers the
next stage. Once the root selects a task, only the child poll remains
outstanding while History records the start. This changes the expected
shutdown count from two to one.
