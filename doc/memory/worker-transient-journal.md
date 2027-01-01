# Transient PostgreSQL loss during batch cancellation

The [opt-in journal](worker-runtime-journal.md) previously mapped target
lookup, insert and confirmation connection failures to permanent ownership
conflicts. A dropped reply after commit and a rollback before confirmation
both left a durable intent that the processor could reconcile.

Transient target SQL errors now use the existing processor retry budget,
rate limiter and deadline. Each retry reads the intent and routed History
before deciding whether to dispatch. An empty History winner permits dispatch
with the original deterministic request ID. A matching winner plus the intent
permits confirmation without another dispatch. A foreign winner is denied.
Permanent SQL errors and inconsistent or missing evidence still fail closed.
Initial lookup and permanent save errors fail closed. Transient selection
inserts use [page save recovery](worker-page-save-recovery.md).
A transient target journal error that exhausts the target budget now requests
an activity retry. A transient resumed page lookup also requests a retry.
The existing activity policy controls backoff. A persistent outage can keep
the job pending until cancellation or timeout.

## Focused eval

`worker-transient-journal.yml` uses the pinned SDK producer and stock Go
peers with one Rust Worker. `JOURNAL_CASE=disabled` selects the existing
single-attempt launcher template. The adapter then explicitly supplies the
journal URL for a separate disposable PostgreSQL database. Only that database
is disconnected. The Worker and both Temporal stores stay online.

The test cuts the eleventh target with ten confirmed, single concurrency and
six pages already selected. This isolates target recovery from page fetching.
The relay withholds the insert reply through ReadyForQuery or interrupts a
sleeping BEFORE UPDATE trigger after History has accepted the cancellation.
A separate connection verifies the unconfirmed intent. The harness disables
new database connections, terminates existing sessions and drops reconnects
until PostgreSQL has rejected at least one. The competing SDK client must
receive its acknowledgement before the harness restores database access.

The checker compares the exact multiset of Worker debug dispatch IDs with
selected runs and UUIDv5 requests, alongside the public counts, the expected activity
attempt, individual History events, durable winners and both exclusions.
The dispatch trace measures calls into the Worker cancellation operation.
It cannot count network retries below that operation. This experiment gives
no guarantee for arbitrary crashes, concurrent pollers, unbounded outages or
an RPC still in flight. The [external fencing requirements](worker-planned-handoff.md)
continue to apply to planned replacement. Stock Go has no journal support.

## Short outage evidence before activity retry support

[Run 53076405094](https://github.com/auenkr/temporal-rs/actions/runs/53076405094)
passed four jobs at `031802f77494195c6f563d73e11cf1de48f52817` with Go
`6f1263af4e13f70502187053004d4680d582e043` and SDK 1.51.0. Worker formatting
and locked all-target Clippy with warnings denied passed. The batcher filter
passed 19 tests with one ignored. The workflow is now manual-only.

| Cut | Refused reconnects | Worker dispatches | Public success / failure |
| --- | ---: | ---: | ---: |
| Lost durable insert reply | 1 | 11 | 11 / 0 |
| Interrupted confirmation | 1 | 11 | 11 / 0 |
| Competitor after durable intent | 1 | 10 | 10 / 1 |

Only the interrupted confirmation reconciled a matching History winner.
The competitor retained its own request ID and the original intent stayed
unconfirmed. Each run had 11 distinct cancellation effects, two exclusions,
14 histories and 14 visibility rows. All three restored database access and
completed on the original activity attempt with the same Worker PID.

## Outage beyond the target retry budget

[Actions run 53078181991](https://github.com/auenkr/temporal-rs/actions/runs/53078181991)
passed all four jobs at `d8e5910f77d6d16bf779740b106bf2affa831fe4` against
the same pinned Go and SDK. Formatting and strict all-target Worker Clippy
passed. The batcher filter passed 19 tests with one ignored. The manual
workflow retains both short (`target`) and extended (`activity`) cases.
This run exercised the three extended cases.

1. Attempt one recorded 51 transient errors on the final target, the initial
   call plus all 50 retries. The coordinator heartbeated the completed prefix
   and returned retryable `BatchJournalUnavailable` without counting that target.
2. With the journal still offline, attempt two failed at resumed page lookup.
   The SDK observed scheduled attempts two and three with their distinct
   application failure messages, the same batch run and saved cursor, and
   running public counts of ten complete, zero failed and eleven total.
3. The relay restored PostgreSQL only after observing scheduled attempt three.
   Every case recorded 51 refused reconnects. History showed the completed
   activity on attempt three. Only page five (zero-based) replayed. All six
   page records and all eleven intents retained attempt one and the original
   batch run. The Worker PID stayed fixed throughout.

| Interrupted operation | Worker dispatches | Successes | Failures |
| --- | ---: | ---: | ---: |
| Durable insert acknowledgement | 11 | 11 | 0 |
| Confirmation after accepted cancellation | 11 | 11 | 0 |
| Competing cancellation after durable insert | 10 | 10 | 1 |

Each expected Worker dispatch ID occurred exactly once. The accepted
cancellation reconciled without another dispatch. The competitor's run had
no Worker dispatch and no confirmed Worker intent. Its denial matched the
foreign History winner. Each case retained two exclusions, 11 canceled
histories and three completed histories. The test covers a fenced single
Worker at the last target. It does not prove safety for arbitrary concurrent
in-flight calls. Interrupted page saves have separate focused coverage.
