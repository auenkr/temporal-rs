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

## Causes

- tokio's `watch::Receiver::has_changed()` is an error once the sender is
  gone, and the activity owns the sender. `unwrap_or(false)` therefore never
  flushed. `Ref::has_changed()` from `borrow_and_update()` still works.
- Rust sends all heartbeats in the background. In Go, `RecordHeartbeat`
  returns after the answer when no throttle interval is open.
- Go opens the interval only after a success or an answer that cancels the
  activity.

**Do not make Rust wait for every heartbeat.** `temporalInvoker.Close` takes
the lock, so from its source Go seems to wait for the timer's heartbeat too.
`293631806` did that and the comparison disproved it: that heartbeat uses the
context of the activity, which `dlCancelFunc` ends before `Close` runs.
`d8866b809` removed the wait. Both languages lose that checkpoint and repeat
the page.

## Evidence

| Commit | Runtime | Run | Result |
|---|---|---|---|
| `d1c5ef5d7` | unfixed | [52585731434](https://github.com/auenkr/temporal-rs/actions/runs/52585731434) | buffered: Go Workers kept it, Rust Workers lost it in both arms; in flight: Go and Rust lost it |
| `293631806` | waits for every heartbeat | [52585951112](https://github.com/auenkr/temporal-rs/actions/runs/52585951112) | differs from the Go SDK |
| `d8866b809` | flush and refusal fixed | [52588415782](https://github.com/auenkr/temporal-rs/actions/runs/52588415782) | 8 live arms pass; the heartbeat sent at once is lost |
| `fbf217363` | all three fixed | [52589772459](https://github.com/auenkr/temporal-rs/actions/runs/52589772459) | 7 of 7 SDK scenarios equal, 8 live arms pass |

On `fbf217363` the [crash takeover](https://github.com/auenkr/temporal-rs/actions/runs/52589770151) (15 targets, none
repeated or skipped, both directions) and the [checkpoint
comparison](https://github.com/auenkr/temporal-rs/actions/runs/52589775014) pass as well.

Each live arm fails a page fetch of a query cancellation of 11 targets, kills
the Worker before the retry and starts the other one. All four directions
report 11 successes and no error, list first from the saved token, and leave
one cancellation request in each target. Both replayers accept the history.
Buffered arms resume with 4 successes saved, in-flight arms with 2.

## Limits

- The [undercount with closing targets](worker-batch-count-parity.md) is
  shared with Go and still **failed**. Targets here stay open, because nobody
  polls for them, so these results say nothing about it.
- The heartbeat sent at once and the refused heartbeat are compared with a
  fake server only, not in a live batch.
- Peers are Go. The Go Frontend has an overlay that refuses the page fetch and
  delays the heartbeat (`evals/worker/testdata/batch_flush_gate.go`).
- Only cancellation, a non-retryable page error and a killed Worker are
  covered. Graceful stops and a heartbeat that outlives its 10 second RPC
  budget are not.

Repeat with `worker-batch-failed-attempt.yml`, which can be started by hand
once it is on main.
