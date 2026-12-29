# SDK retry checkpoints across History replacement

The [manual workflow](../../.github/workflows/temporal-sdk-retry-history.yml)
selects only `CANARY_RETRY_HISTORY=true`. It runs two independent
PostgreSQL database pairs on Actions. The Go Frontend, Matching, system
Worker and public SDK application stay in place. One History process
stops gracefully and the opposite implementation starts. The separate
[static comparison](sdk-parallel-retries.md) keeps its original
one-second retry interval and homogeneous service sets.

The live workflow schedules three non-eager activities with a constant
45-second retry interval, a three-second heartbeat timeout, a 30-second
start-to-close timeout and a three-attempt limit. The SDK waits for
Describe to report all three scheduled for attempt two. A successful
handoff requires all of the following.

* Before shutdown and again after startup, the [SQL reader](../../evals/cmd/check-canary-sql/retry.go)
  requires the same three pending rows, attempts, schedule IDs, checkpoint
  strings, heartbeat timestamps and future retry deadlines. The failure
  lane must retain a RetryProbe failure and both timeout lanes must retain
  heartbeat failures. A deadline that has already passed fails the check.
* The SDK reads the same seven-event prefix from both History owners.
  SQL reconciles the open branch, run, shard, current pointer and
  visibility. Each open sample rejects five mutations.
* Attempt two restores `failure/1`, `timeout/1` and `exhaust/1`.
  Attempt three restores the corresponding `/2` values. The first
  two activities return their restored values. The third returns a
  typed heartbeat timeout with maximum attempts reached and last
  details `exhaust/3`. A single durable terminal event must link to
  each activity's final start.
* SDK replay and two cursor traversals check the terminal history.
  The closed branch must match the open branch, with no pending
  activity rows and a rejected stale current pointer.

This scope excludes abrupt loss, deadline expiry while stopped, late
completion of a superseded attempt and replacement of other services.

## Ungated timing finding remains open

[Job 162571219875](https://github.com/auenkr/temporal-rs/actions/runs/52544692544/job/162571219875)
at `6e0cad521` failed both post-replacement SQL gates. Preserve
[artifact 18155475873](https://github.com/auenkr/temporal-rs/actions/runs/52544692544/artifacts/18155475873)
and that revision for the unblocked poll configuration. Both owners
persisted attempt two, no start and three future retry times. All six
second callbacks restored the expected first checkpoint before the
launcher finished checking the new History process. The failure lane
was already on attempt three at both second SQL reads.

| Source → replacement | Activity | SQL scheduled UTC | Callback log UTC | Approximate seconds early |
|---|---|---|---|---:|
| Go → Rust | failure | 14:53:08.134 | 14:52:29.405 | 38.729 |
| Go → Rust | timeout | 14:53:12.120 | 14:52:29.412 | 42.708 |
| Go → Rust | exhaust | 14:53:12.120 | 14:52:29.282 | 42.838 |
| Rust → Go | failure | 14:53:25.460 | 14:52:45.723 | 39.737 |
| Rust → Go | timeout | 14:53:29.438 | 14:52:45.726 | 43.712 |
| Rust → Go | exhaust | 14:53:29.438 | 14:52:45.688 | 43.750 |

The callback column uses Actions log timestamps on 2026-12-29.
The unblocked fixture did not retain the server start timestamp for
attempt two. Those log offsets are observations of delivery only.
The SQL due field is ActivityInfo.ScheduledTime for the next attempt.
It differs from the three-second heartbeat timeout that ended the
preceding attempt. The last heartbeat is also distinct from the time
History recorded the attempt's failure and calculated the backoff.

[Static controls](sdk-parallel-retries.md) use one-second backoffs
without replacement and do not retain attempt-two deadlines or start
clocks. The [Go-only eager control](history-eager-retry-backoff.md)
checks poll return against a 30-second deadline after two crashes.
Its first delivery bypasses Matching. [Standalone retries](history-non-eager-renewal-swap.md)
use CHASM. Neither reproduces the same non-eager SDK handoff. The
[replication trace](history-sync.md#dispatch-attribution) identifies
surviving transfers in another topology. There is no task-ID correlation
here to distinguish transfer redelivery from timer dispatch. No cause
or language-specific difference is established.

## Isolating saved progress

At `5de01ede9` the SDK interceptor admits three initial activity polls.
Empty and failed polls return their permits. Subsequent polls wait until
the SQL and SDK post-replacement reads finish. This leaves workflow
polls active and does not pause the activities in History. Release does
not wait for a retry deadline. The gate verifies persistence independently
of retry timing. The checker prints SDK start minus SQL due in nanoseconds,
so negative values remain visible even if progress checks pass.

[Paired job 162577682309](https://github.com/auenkr/temporal-rs/actions/runs/52546558764/job/162577682309)
passed the saved-progress assertions at `5de01ede9`. The
[artifact](https://github.com/auenkr/temporal-rs/actions/runs/52546558764/artifacts/18154264778)
has SHA-256 `d3d6b5952ee205c72af4ac76c91f0ab5a83d541ae0727cf535fabba30ea00bf4`.
Both public Describe samples matched the SQL payloads, last heartbeat
times and next attempt times for all three IDs. Each arm had nine
callbacks, three terminal activity events, 23 history events, the
expected typed error and successful replay. No activity rows remained.

**Timing remains unresolved.** All six second attempts started early
even with the barrier. Below, timestamps are Unix nanoseconds. Start
is the server-provided SDK ActivityInfo.StartedTime. Due is the persisted
next-attempt time confirmed by Describe. The SDK ScheduledTime refers
to the original schedule and must not be used as the retry deadline.
The checker repeats diagnostic lines during mutations. Count each
run and activity ID once.

| History | Activity | SQL due | Server start | Start minus due, seconds |
|---|---|---:|---:|---:|
| Go → Rust | failure | 1798556564951889017 | 1798556529963015094 | −34.989 |
| Go → Rust | timeout | 1798556567943090685 | 1798556529975673546 | −37.967 |
| Go → Rust | exhaust | 1798556568941189631 | 1798556529968334874 | −38.973 |
| Rust → Go | failure | 1798556633703730225 | 1798556598715477712 | −34.988 |
| Rust → Go | timeout | 1798556637688146243 | 1798556598709985330 | −38.978 |
| Rust → Go | exhaust | 1798556637688203689 | 1798556598712840839 | −38.975 |

Go → Rust used run `01a2c252-8de8-7844-a0aa-ee90adb57240`.
Rust → Go used `2f104ce7-0879-4eb0-a271-d2ef2129a2d6`.
The first SQL sample on each side preceded the second start. The
second SQL sample and public read also completed before polls resumed.

[Retained verification](https://github.com/auenkr/temporal-rs/actions/runs/52548104630/job/162583002041)
at `356da98fd` verified both artifact digests, Go pin, producer
revisions and all 35 manual triggers. All four SDK histories replayed
against the combined client. The checker rejected eight static and
fourteen live mutations. Ordered outcomes matched across all four
runs. Take the net change from `fd516d91d` through the documented
manual tip (code `b3170d4d6`). No service changes or temporary
verification triggers are needed.
