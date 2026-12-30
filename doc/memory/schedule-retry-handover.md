# Schedule start retries across a History handover

How CHASM retries a scheduled start, at Go pin 6f1263af4
(`chasm/lib/scheduler/invoker_tasks.go`), and what Rust takes over.

## Go's rules

The buffered start stores all retry state: `Attempt` and `BackoffTime`.

* Attempts 1 to 10 make a call. Attempt 11 is dropped by `Execute` without a
  call, so a start waits ten times and is called ten times.
* A transient error or a deadline exceeded is retried: `Attempt` grows by one
  and `BackoffTime` becomes now plus `initial * 2^(attempt-1)`, capped at the
  maximum and then reduced by up to 20% at random. Any other error drops the
  start at once.
* `scheduler.retryPolicy.initialInterval` (1s) and
  `scheduler.retryPolicy.maxInterval` (1m) are read at each failure, per
  namespace. They have no expiration.
* A drop changes no counter. A limited action that the start took is not given
  back, and the start is not counted as missed.
* The wait is a pure `processBuffer` task on the Invoker, due at the backoff.
  It moves `LastProcessedTime` to now, and only then is the start eligible:
  `BackoffTime <= LastProcessedTime`. The same transaction adds `execute`.
* The time limit `startWorkflowDeadline` does not apply here, see
  [schedule-catchup-window.md](schedule-catchup-window.md).

### Several starts

* The generator buffers every due boundary, whatever is still waiting. An
  action is missed only if `now - time` exceeds the window when the generator
  looks at it, so the time that a start then spends in the buffer does not
  count.
* All starts of one generator run get the same conflict token, from which the
  request IDs are made.
* A full buffer (`scheduler.maxBufferSize`, 1000, waiting starts included)
  drops the later actions of the run. `Info.BufferDropped` counts them.
* `processBuffer` takes a remaining action and advances the token for each
  start that it readies. Starts beyond the remaining actions disappear without
  a count.
* `processBuffer` moves `LastProcessedTime` for all, so a new boundary also
  readies older starts whose backoff has just ended.
* `Execute` calls up to `scheduler.maxActionsPerExecution` (5) eligible starts
  at once and writes all outcomes together. If more are eligible it adds
  itself again.
* The generator runs after `Execute` only if something started.

## In Rust

`scheduler/retry.rs` has the rules, `process_scheduler_outbound` in
`engine/scheduler.rs` makes the calls and records all outcomes with
`record_scheduler_outcomes`. After the calls it reads the attempts again under
a new lease and skips each start that another worker has moved.

`generate` in `scheduler/active.rs` does the work of Go's generator and of the
`processBuffer` that follows it in one transaction. `active::pending` guards
every use of the buffer: each start must be an untracked ALLOW_ALL start of a
boundary of the current spec that the generator has passed, with an ID that
this schedule can have.

Two traps:

* A pure task that is still valid after it ran is an error in the CHASM timer
  queue. `generate` must therefore move `last_processed_task_time` on every
  path, also when it does nothing because a start is waiting.
* A conflict token no longer equals the action count plus one: a dropped start
  and a retry both write without an action. The dispatch searches the last
  2000 tokens, since a start keeps its token while others are taken.

## Comparisons

* `recordRetries` in `evals/chasm/scheduler_invoker_test.go.txt` runs Go's
  `Execute` and `ProcessBuffer` under two retry policies, with unlimited, one
  and three actions, before and after an update: whole chains up to the drop,
  ten outcomes at attempts 1, 2 and 10, and two starts at once. The test in
  `retry.rs` loads each state of Go and must reach the same state, request,
  tasks and next action. Only the jitter is compared as a range. chasm.yml
  runs both.
* `scheduler_retry_*` in `evals/internal/scenarios/scheduler_retry.go`, part of
  `scheduler_update_handoff`, stops Frontend before a boundary and replaces
  History while attempt 7 is waiting. The stored start must not change before
  it is due. Then it runs once and the next action follows on time, or, with
  Frontend down again, it is dropped at attempt 11 and the action is not given
  back.

Four things that broke the live test, none in the retry code:

* A History that never called Frontend blocks on its first call when Frontend
  is down, and does not fail, so Go counts no attempt. Each History starts one
  workflow first.
* Rust creates no schedule with an interval below 5 seconds.
* A client that lived through the Frontend outage can still be backing off.
* Go Frontend hung on shutdown when it was stopped 2 seconds after a restart,
  0.5 seconds after a worker started to poll. By the log it waited for that
  handler, which is inferred. The limits now run before the other two.

## Evidence

| Commit | Actions run | Result |
| --- | --- | --- |
| 5bea86759 | [52603375511](https://github.com/auenkr/temporal-rs/actions/runs/52603375511) | 652 rows: Rust continues each start of Go like Go, and refuses two pending starts |
| e306d11a2 | [52605347807](https://github.com/auenkr/temporal-rs/actions/runs/52605347807) | Live Go baseline passed; Go to Rust passed: attempt 7 kept, started 25ms after it was due. The rest failed on the interval above |
| 36a410367 | [52614708036](https://github.com/auenkr/temporal-rs/actions/runs/52614708036) | Both directions passed with a start, and the limit from Go to Rust. The limit from Rust to Go failed on the client backoff above |
| 7caae3a0a | [52621645705](https://github.com/auenkr/temporal-rs/actions/runs/52621645705) | All four passed in both directions. The run itself is red: at the end Go Frontend, restarted 2 seconds before, did not stop within 60 seconds |
| 8c007b828 | [52629934814](https://github.com/auenkr/temporal-rs/actions/runs/52629934814) | All four passed in both directions, with the Go baseline; the run is green |
| 5356e1e02 | [52604772576](https://github.com/auenkr/temporal-rs/actions/runs/52604772576) | `scheduler_recurring` still passes |
| 5356e1e02 | [52604761985](https://github.com/auenkr/temporal-rs/actions/runs/52604761985) | `scheduler_once` still passes, with its late start |
| 5356e1e02 | [52605492402](https://github.com/auenkr/temporal-rs/actions/runs/52605492402) | `scheduler_catchup` still passes, traced |
| 5356e1e02 | [52604783828](https://github.com/auenkr/temporal-rs/actions/runs/52604783828) | `scheduler_unlimited`: passed with Rust History; the run failed twice, both times with Go History, on the reconnect race in [chasm.md](chasm.md) |

Each live run had one iteration for each direction, on PostgreSQL, with a
maximum of 20 seconds from `config/scheduler-update.yaml`.

## Frontend readiness between cases

Run 52636926644 passed all five Go baseline cases. Both candidate limit
cases passed, then scheduler_retry_return reported a refused connection
after Rust History took over and before any attempt trace. The remaining
takeover passed. The original error lacked a call label. DescribeNamespace
still used the long-lived SDK connection after a Frontend outage.

This setup read now uses a new connection with a five-second deadline and
gRPC WaitForReady. Errors identify the direction, limit mode and namespace.
No case or schedule action is retried by the fixture change. The attempt,
timing, request ID and durable result checks are unchanged.

## Limits

* When a limited schedule uses its last action, Go moves the generator mark to
  now and Rust leaves it at the last boundary. Nothing reads it afterwards
  unless the schedule is updated, which has its own mark.
* A call cancelled by a stopping server is not recorded. The transfer task
  repeats it with the same attempt and request ID.
* Rust neither arms nor keeps Go's idle task, as before.
* Still refused: BUFFER and SKIP policies with a pending start, attempt 0 or
  -1, manual starts outside the chain fixtures, paused schedules, and an
  update, close or reverse migration while a start is pending.
