# Batch checkpoints of a failed activity attempt

Go `6f1263af4e13f70502187053004d4680d582e043`, Go SDK v1.51.0. A retry of
`BatchActivityWithProtobuf` goes on from the last heartbeat the server has.
The [crash takeover](worker-batch-progress.md) does not show what the Worker
does with its latest checkpoint when an attempt *fails*. The shared activity
runtime, `temporal-workflow/src/worker/activity.rs`, differed from the Go SDK
there, for every Rust activity and not only batches.

| Heartbeat | Go | Rust before | Rust now |
|---|---|---|---|
| Held back by the throttle, attempt fails | sent before the failure | **lost** | as Go |
| Held back, attempt completes | not sent | not sent | not sent |
| Sent at once, attempt ends before the answer | stored first | **lost** | as Go |
| Held back, then sent by the timer, attempt ends before the answer | dropped | dropped | dropped |
| After one that the server refused, activity goes on | sent at once | **waited for the interval** | as Go |
| Gets no answer within its time | activity goes on, next one sent at once | as Go | as Go |
| Server unavailable for all of its time | activity goes on, next one sent at once | **activity cancelled** | as Go |
| On its way when the Worker is told to stop | dropped, attempt reported as failed | as Go | as Go |
| Held back when the Worker is told to stop | dropped, attempt reported as failed | dropped | **sent first**, see below |
| Held back when a Worker with a stop timeout is told to stop | sent at once, later ones too | **held until the interval or the attempt ends** | as Go |

## Causes

- tokio's `watch::Receiver::has_changed()` is an error once the sender is
  gone, and the activity owns the sender. `unwrap_or(false)` therefore never
  flushed. `Ref::has_changed()` from `borrow_and_update()` still works.
- Rust sends all heartbeats in the background. In Go, `RecordHeartbeat`
  returns after the answer when no throttle interval is open.
- The retry loop of the Go SDK waits until the deadline and returns
  `DeadlineExceeded`, whatever the calls failed with. That does not cancel the
  activity, although a comment in `internalHeartBeat` says that errors that
  lasted so long do. Rust returned the last `Unavailable` early and cancelled.
  `Client::call_within` now does what Go does, for all calls of a Worker.
- Go opens the interval only after a success or an answer that cancels the
  activity.

**Do not make Rust wait for every heartbeat.** `temporalInvoker.Close` takes
the lock, so from its source Go seems to wait for the timer's heartbeat too.
`293631806` did that and the comparison disproved it: that heartbeat uses the
context of the activity, which `dlCancelFunc` ends before `Close` runs.
`d8866b809` removed the wait. Both languages lose that checkpoint and repeat
the page.

## Graceful stop

A Worker in the server has no stop timeout, in Go and in Rust: activities are
cancelled right after `ShutdownWorker`. Both report the attempt as failed, so
the retry waits for its 10 second backoff and not for the heartbeat timeout.

They differ in one point, on purpose. When the Go SDK stops, it starts to send
the details it held back and cancels their context at once. In 20 of 20 runs
against a fake server and in both live arms they did not arrive. Rust sends
them before it reports the failure, as after any other failure, within the
second it has. The next attempt, in Go or Rust, then goes on one page later. No
target is skipped, because a checkpoint only covers finished pages.

The failure texts differ too: `failed to fetch next page: context canceled` in
Go, `unexpected activity cancel error: canceled` in Rust. Both are retried.

### With a stop timeout

`perNamespaceWorkerOptions` has a `WorkerStopTimeout`, but neither server passes
it to its Workers, so it is always zero in production. The workflow
patches both servers in its disposable checkout to use `BATCH_STOP_TIMEOUT`.
The repo has no startup change.

With a stop timeout the Go SDK sends what it held back as soon as the Worker
stops, and its throttle has no effect from then on. Rust held on to it. A Worker
that was killed during its stop timeout therefore lost a page that a Go Worker
had saved: Go delivered it 20 ms after SIGTERM, Rust had not after 4 seconds.
`1f2474648` ends the throttle in Rust when a Worker with a stop timeout stops.
Without a stop timeout nothing changed.

## Frontend outage

The live test crashes the only Frontend for longer than a heartbeat may take,
with a heartbeat timeout of 60 seconds. The Worker gives the heartbeat up,
keeps the attempt and completes the batch in attempt 1 with the same process.
Operations are retried during the outage and do not count as errors.

### During a page fetch

Go lists and counts workflows with the SDK client, which repeats a call after
`Unavailable` for 10 seconds. Rust asked the server's own client once. A
Frontend that was away for 0.3 seconds during a page fetch therefore cost the
Rust Worker its attempt (`failed to fetch next page: transport error`) and the
10 second backoff, and nothing in Go. `dd83e7aa5` repeats the call as the SDK
does, with the function that the calls of a Worker use, `repeat_within`. The
failure text is now that of Go too: `context deadline exceeded`.

Batches of activities and Nexus operations call `WorkflowService()` in Go, which
repeats nothing, and Rust still does not either.

The fixture holds a fetch in the Frontend and then kills the Frontend:

| Mode | Frontend | Worker | Attempt 1 | Taken over from | Repeated |
|---|---|---|---|---|---|
| `refetch` | back at once | goes on | completes | - | nothing |
| `loss` | back once the fetch failed | reports, then replaced | failed | the newest checkpoint, 6 of 8 done | 2 |
| `losscrash` | back once the fetch failed | killed during the outage | heartbeat timeout | the first checkpoint, 2 of 8 done | 6 |

The replacement completes attempt 2. It repeats exactly the operations after
the checkpoint, with the same request IDs in Go and Rust, and each target has
one cancellation request in its history.

### During the first count

A batch counts its targets before it lists them, and has no checkpoint yet. The
fixture holds that count and kills the Frontend, with a heartbeat timeout of 60
seconds:

| Mode | Frontend | Worker | Go, attempt 1 | Rust that counts once |
|---|---|---|---|---|
| `recount` | back at once | goes on | completes | fails at once, needs attempt 2 |
| `countloss` | back once the count failed | reports, then replaced | failed after 10 s, `DeadlineExceeded`, `context deadline exceeded` | failed at once, `Unavailable`, `transport error` |
| `countcrash` | back once the count failed | killed during the outage | heartbeat timeout, after trying for 10 s | heartbeat timeout, without trying again |

In the last two the replacement, Go or Rust, counts once more, starts from the
first page and repeats no cancellation: 11 of 11, no error, one request in each
target. The cost of counting once was an attempt and its backoff, not a wrong
result. `dd83e7aa5` had already made Rust repeat the count.

With that, Rust passes `recount` and `countcrash` like Go, and its `countloss`
attempt fails after 10 seconds with the type and text of Go.

**Open: a Rust Worker lost the report of that failure once.** In `countloss`
Rust to Rust the count failed after 10.04 s and the Frontend was started again
0.26 s later, but the server never got the failure. The attempt ended 60 seconds
after its start with a heartbeat timeout. Rust to Go passed in the same job, and
so did both Go Workers, so it depends on timing. The report is sent while the
Frontend is away and should be repeated for 10 seconds (`Client::call`). The
cause is **not known**: the run kept no server logs. Print the Worker's log when
the test fails, look for `Failed to report an activity`, and repeat `countloss`
for Go too before changing anything. One guess to check is that a call to the
starting Frontend fails with a code that is not repeated. The test stopped
there, so the takeover after it was not seen.

When an outage starts long before a fetch, a Go Worker can fail that fetch even
though the Frontend is back, probably because its gRPC client still waits to
connect again. That happened once with an earlier crash point of the `outage`
mode, which now crashes the Frontend after the last page was fetched.

## Heartbeat timeout

The first heartbeat of a batch opens an interval of 8 seconds and the server
waits 10. If the one after it gets no answer, the attempt times out while that
call is still under way. The next attempt starts from the first checkpoint and
repeats a page, with the same result in all four directions. Longer heartbeat
timeouts are where the outage matters: with 75 seconds or more, a Frontend that
is away for 10 seconds does not time the attempt out, but Rust ended it.

A Worker that lives on can get the next attempt itself while the first one still
waits for a page (`alive`) or still cancels targets (`late`). Go and Rust both
start again from the first checkpoint, end the old attempt and leave one
cancellation request in each target.

## Evidence

| Commit | Runtime | Run | Result |
|---|---|---|---|
| `d1c5ef5d7` | unfixed | [52585731434](https://github.com/auenkr/temporal-rs/actions/runs/52585731434) | buffered: Go Workers kept it, Rust Workers lost it in both arms; in flight: Go and Rust lost it |
| `293631806` | waits for every heartbeat | [52585951112](https://github.com/auenkr/temporal-rs/actions/runs/52585951112) | differs from the Go SDK |
| `d8866b809` | flush and refusal fixed | [52588415782](https://github.com/auenkr/temporal-rs/actions/runs/52588415782) | 8 live arms pass; the heartbeat sent at once is lost |
| `fbf217363` | all three fixed | [52589772459](https://github.com/auenkr/temporal-rs/actions/runs/52589772459) | 7 of 7 SDK scenarios equal, 8 live arms pass |
| `7526ee5d0` | as before, stops and timeouts compared | [52594392526](https://github.com/auenkr/temporal-rs/actions/runs/52594392526) | 16 live arms pass; the outage cancels the Rust activity |
| `5cab59d2c` | outage fixed | [52597955900](https://github.com/auenkr/temporal-rs/actions/runs/52597955900) | 10 of 10 SDK scenarios equal, 16 live arms pass |
| `3e96955f3` | as before, stop timeout, outage and running Worker compared | [52602938309](https://github.com/auenkr/temporal-rs/actions/runs/52602938309) | Rust loses the held checkpoint in both `gracekill` arms and in the SDK scenario `grace-held`; the control job, with the old outage behaviour, loses the Rust attempt to a heartbeat timeout |
| `1f2474648` | stop timeout fixed | [52603873831](https://github.com/auenkr/temporal-rs/actions/runs/52603873831) | 13 of 13 SDK scenarios equal, 34 live arms pass |
| `dc6e1890a` | same, Frontend crashes after the last page | [52606215153](https://github.com/auenkr/temporal-rs/actions/runs/52606215153) | same result |
| `38c9500c3` | page fetch asked once, Frontend lost during it | [52623233325](https://github.com/auenkr/temporal-rs/actions/runs/52623233325) | Go passes; Rust needs attempt 2 in `refetch` and gives up at once in `loss` and `losscrash` |
| `dd83e7aa5` | page fetch repeated | [52623308430](https://github.com/auenkr/temporal-rs/actions/runs/52623308430) | all 44 live arms, 13 SDK scenarios and the unit tests pass |
| `732b81d3a` | control: count asked once, Frontend lost during it | [52642474102](https://github.com/auenkr/temporal-rs/actions/runs/52642474102) | Go passes; Rust needs attempt 2 in `recount` and gives up at once in `countloss` and `countcrash` |
| `91cca0c42` | count repeated, as since `dd83e7aa5` | [52642492910](https://github.com/auenkr/temporal-rs/actions/runs/52642492910) | **`countloss` Rust to Rust fails**, see above. At 03:16 UTC on 2026-12-30, 22 of 32 live jobs had passed, 1 had failed and 9 had not finished: `inflight`, `refetch` and `loss` for both, `drain` for Go, `grace` and `alive` for Rust. Unit tests, clippy and 13 SDK scenarios pass |

On `fbf217363` the [crash takeover](https://github.com/auenkr/temporal-rs/actions/runs/52589770151) (15 targets, none
repeated or skipped, both directions) and the [checkpoint
comparison](https://github.com/auenkr/temporal-rs/actions/runs/52589775014) pass as well. So do the [takeover](https://github.com/auenkr/temporal-rs/actions/runs/52597852159)
and the [comparison](https://github.com/auenkr/temporal-rs/actions/runs/52597856769) on `00ead9377`, which has the runtime of
`5cab59d2c`, and on `1f2474648` ([takeover](https://github.com/auenkr/temporal-rs/actions/runs/52603871777), [comparison](https://github.com/auenkr/temporal-rs/actions/runs/52603877014)), and on `dd83e7aa5` ([takeover](https://github.com/auenkr/temporal-rs/actions/runs/52623342854), [comparison](https://github.com/auenkr/temporal-rs/actions/runs/52623347724)).

The control job ran with the earlier crash point only. Its Go arm failed too, by
the page fetch described above, so only the reason for the Rust failure counts.

The 44 live arms of `dd83e7aa5` are 32 failed attempts (eight modes, four directions), 4 drains
within the stop timeout and 8 with a Worker that goes on. Before `38c9500c3`
there were 34, without the page fetch modes. Each of the 32 ends an attempt at a query cancellation of 11 targets, kills or
stops the Worker before the retry and starts the other one. All four directions
report 11 successes and no error, list first from the saved token, and leave
one cancellation request in each target. Both replayers accept the history.
Buffered arms, arms with a stop timeout and stopped Rust Workers leave 4
successes saved, `loss` 6 and the others 2.

## Limits

- The [undercount with closing targets](worker-batch-count-parity.md) is
  shared with Go and still **failed**. Targets here stay open, because nobody
  polls for them, so these results say nothing about it.
- The heartbeats that are sent at once or refused are compared with a fake
  server only, not in a live batch.
- An outage is one crash of the only Frontend, for up to 24 seconds.
- The failed page fetches and counts are those of workflow batches. For
  activities and Nexus operations the difference is only read from the source.
- Stop timeouts were only tested with the CI patch, as no server sets one.
- Peers are Go. The Go Frontend has an overlay that refuses or holds the page
  fetch and holds the count and the heartbeat (`evals/worker/testdata/batch_flush_gate.go`).
- Only cancellations are covered, with one Worker at a time.
- The Go SDK also gives up, and cancels, when `ResourceExhausted` comes with a
  retry delay beyond the deadline. Rust does not read that delay.
- What History does with retries and timers is not looked at here.

Repeat with `worker-batch-failed-attempt.yml`, which can be started by hand
once it is on main.

## Isolating the missing count failure report

[Run 52642492910](https://github.com/auenkr/temporal-rs/actions/runs/52642492910)
tested `91cca0c42`. The source and fixture are unchanged at follow-up base
`88e097ff3`. Only the workflow trigger and notes differed. The separate `outage`
mode passed for both Workers. These are the `countloss` observations from
[Go](https://github.com/auenkr/temporal-rs/actions/runs/52642492910/job/162945545854)
and [Rust](https://github.com/auenkr/temporal-rs/actions/runs/52642492910/job/162945545698).

| First Worker → intended replacement | Failure marker after crash | Frontend away | First attempt observed by Describe |
|---|---:|---:|---|
| Go → Go | 9.940 s | 10.198 s | DeadlineExceeded |
| Go → Rust | 9.941 s | 10.200 s | DeadlineExceeded |
| Rust → Go | 9.938 s | 10.198 s | DeadlineExceeded |
| Rust → Rust | 10.040 s | 10.302 s | heartbeat timeout |

`loseFrontend` measures when it sees a Worker log marker. The Rust marker in
`batcher/activity.rs` precedes returning the error. `worker/activity.rs` then
reports it with `RespondActivityTaskFailed`. That call has its own 10 s budget
in `worker/rpc.rs`. A nonretryable error can end it early. The Frontend interval
ends when `StartService` returns, before the test client's Describe succeeds.
The failed assertion precedes killing the first Worker and launching its
replacement. Replacement behavior cannot explain this failure. The binary-only
artifact cannot establish whether the RPC was attempted, rejected or exhausted.

Manual `countloss_only=true` builds once and runs just the two first-Worker
jobs with both replacements each. The default still runs the full suite.
Artifacts `countloss-go` and `countloss-rust` retain `flush.log` and per-arm
Worker and Frontend logs for seven days even on assertion failure. Compare
`Failed to report an activity` and its status with the earlier count marker,
`A call failed until its deadline` and Frontend startup times. A deadline log
alone does not identify the RPC. The 60 s heartbeat, expected retryable
DeadlineExceeded report, 9–11 s count window, empty checkpoint, attempt 2,
replays and 11 unique cancellations remain required. No runtime change or new
Actions run accompanied this diagnostic change. Artifact capture is unverified.

### Focused verification on 4877b9cb0

[Run 52670145148](https://github.com/auenkr/temporal-rs/actions/runs/52670145148)
passed [Go](https://github.com/auenkr/temporal-rs/actions/runs/52670145148/job/163002968285)
and [Rust](https://github.com/auenkr/temporal-rs/actions/runs/52670145148/job/163002968304).
Downloaded `countloss-go` (18208900047) and `countloss-rust` (18208171000).
Each contained `flush.log` plus both Worker and both Frontend logs per case.

| First → second | Count failure observed | Frontend away |
|---|---:|---:|
| Go → Go | 9.947 s | 10.206 s |
| Go → Rust | 9.945 s | 10.202 s |
| Rust → Go | 9.940 s | 10.199 s |
| Rust → Rust | 10.039 s | 10.298 s |

Each first attempt recorded retryable `DeadlineExceeded` with `context deadline
exceeded` and no checkpoint. Attempt 2 counted once, repeated no cancellations
and finished 11/11 with zero errors. Both replayers accepted all 12 events in
each case. Both initial Rust Workers logged connection refusal at the count
deadline and the batch failure in the same millisecond. Neither logged `Failed
to report an activity`. The restarted Frontend listeners logged startup 111 ms
and 185 ms after those markers respectively. These logs do not count report
RPC attempts.

**Original failure still open.** Rust → Rust passed within 1 ms of the old
count timing and 4 ms of the old outage duration. This verifies capture on
success and one successful recovery per combination. It does not demonstrate
a runtime fix, establish a cause or verify capture during another failure.

### Failure report reconnect isolation on ae385ed69

[52735399820](https://github.com/auenkr/temporal-rs/actions/runs/52735399820)
passed two connection cuts on `78e7338b5`.
[52736031399](https://github.com/auenkr/temporal-rs/actions/runs/52736031399)
passed both plus the delayed listener on `479202da2` (3 passed, 8 filtered,
16.55 s). Both runs passed rustfmt. The focused filter is
`cargo test --locked -p temporal-workflow --test activity_heartbeat count_report_ -- --nocapture --test-threads=1`
under rust/ on a disposable Actions runner.

The real Rust activity Worker polls a loopback test Frontend through a TCP
relay. All three cases use a 60 s heartbeat timeout and validate the token,
namespace, identity, retryable DeadlineExceeded type and context deadline
exceeded message on every received failure report.

- Closing the poll connection before returning the count error allowed the
  report to arrive on a new connection.
- Holding the first report inside the handler and disconnecting before a reply
  produced a second delivery and one accepted report. The first handler did
  not commit anything.
- Closing the listener and connection before issuing CountWorkflowExecutions
  on the shared channel exercised the standard ten-second retry budget. The
  count reached DeadlineExceeded, then the relay rebound 260 ms after the
  marker. The Worker reconnected and reported the failure. The observed
  sequence was activity running, disconnected, count deadline, listening,
  reconnected, ended failed. The gates control event order. Retry jitter and
  actual reconnect time remain variable.

The first two cases inject the application error. The third checks the actual
count RPC status before constructing the same error. These tests isolate the
report path and do not run the batcher, Go Frontend initialization or History
persistence. They do not reproduce or fix the lost report in 52642492910.
No shared RPC or runtime changes. The temporary branch trigger was removed.
