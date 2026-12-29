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

A page fetch is different: it fails the attempt after 10 seconds, in both
languages. In one run the *Go* Worker needed a second attempt for that reason
(`failed to fetch next page: context deadline exceeded`). Its history does not
say when the fetch began. The likely cause is the reconnect backoff of its gRPC
client, which can outlast the outage. The test now crashes the Frontend after
the last page was fetched.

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

On `fbf217363` the [crash takeover](https://github.com/auenkr/temporal-rs/actions/runs/52589770151) (15 targets, none
repeated or skipped, both directions) and the [checkpoint
comparison](https://github.com/auenkr/temporal-rs/actions/runs/52589775014) pass as well. So do the [takeover](https://github.com/auenkr/temporal-rs/actions/runs/52597852159)
and the [comparison](https://github.com/auenkr/temporal-rs/actions/runs/52597856769) on `00ead9377`, which has the runtime of
`5cab59d2c`, and on `1f2474648` ([takeover](https://github.com/auenkr/temporal-rs/actions/runs/52603871777), [comparison](https://github.com/auenkr/temporal-rs/actions/runs/52603877014)).

The control job ran with the earlier crash point only. Its Go arm failed too, by
the page fetch described above, so only the reason for the Rust failure counts.

The 34 live arms are 24 failed attempts (six modes, four directions), 4 drains
within the stop timeout and 6 with a Worker that goes on. Each of the 24 ends an attempt at a query cancellation of 11 targets, kills or
stops the Worker before the retry and starts the other one. All four directions
report 11 successes and no error, list first from the saved token, and leave
one cancellation request in each target. Both replayers accept the history.
Buffered arms, arms with a stop timeout and stopped Rust Workers leave 4 successes saved, the others 2.

## Limits

- The [undercount with closing targets](worker-batch-count-parity.md) is
  shared with Go and still **failed**. Targets here stay open, because nobody
  polls for them, so these results say nothing about it.
- The heartbeats that are sent at once or refused are compared with a fake
  server only, not in a live batch.
- The outage is one crash of the only Frontend, for 18 to 24 seconds.
- Stop timeouts were only tested with the CI patch, as no server sets one.
- Peers are Go. The Go Frontend has an overlay that refuses or holds the page
  fetch and holds the heartbeat (`evals/worker/testdata/batch_flush_gate.go`).
- Only cancellations are covered, with one Worker at a time.
- The Go SDK also gives up, and cancels, when `ResourceExhausted` comes with a
  retry delay beyond the deadline. Rust does not read that delay.
- What History does with retries and timers is not looked at here.

Repeat with `worker-batch-failed-attempt.yml`, which can be started by hand
once it is on main.
