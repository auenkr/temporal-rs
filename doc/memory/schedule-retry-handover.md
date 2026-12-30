# Schedule start retries across a History handover

How CHASM retries a scheduled start, at Go pin 6f1263af4
(`chasm/lib/scheduler/invoker_tasks.go`), and what Rust takes over.

## Binary reuse for the live comparison

The `scheduler_update_handoff` scenario in `.github/workflows/evals.yml`
uses the shared `go-server-tools` and production `rust-release` actions from
`d833eb10e`. The retry and ready cases take Frontend down in the harness;
they do not require the long-outage transport overlay or watcher timers.
An exact verified hit skips the corresponding build. Changed Rust sources
can cause a cold build even when the pinned Go tools hit. The harness is
always built from this checkout.

Keep the Go overlay and Rust feature selectors independent. In particular,
long-outage runs still build the blocker overlay and `eval-watcher-timers`;
production binaries must not replace either. The earlier live results below
predate the action import. No new run was dispatched for this change.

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
  ten outcomes at attempts 1, 2 and 10. With several starts it runs up to 330
  seconds of failures against a window of 12 seconds and the default, no limit, 4
  and 40 actions, mixed outcomes, a generator that comes 123 seconds late, and
  1004 due actions for a buffer of 1000. The test in
  `retry.rs` loads each state of Go and must reach the same state, request,
  tasks and next action. Only the jitter is compared as a range. chasm.yml
  runs both.
* `scheduler_retry_*` in `evals/internal/scenarios/scheduler_retry.go`, part of
  `scheduler_update_handoff`, stops Frontend before a boundary and replaces
  History while attempt 7 is waiting. The stored start must not change before
  it is due. Then it runs once and the next action follows on time, or, with
  Frontend down again, it is dropped at attempt 11 and the action is not given
  back.
* `scheduler_retry_due_*` in `evals/internal/scenarios/scheduler_retry_due.go`,
  in the same run, keeps Frontend down for four boundaries of 10 seconds with
  a window of 20 seconds, then replaces History. Two starts are then older
  than the window. All six actions must run once and none may be missed.
* `scheduler_ready_*` in `evals/internal/scenarios/scheduler_ready.go`, in the
  same run, has more ready starts than one task sends. Frontend stays down for
  eight boundaries of 5 seconds, and History after them until every backoff has
  ended. The last owner then finds eight ready starts and, in the ones without
  a third owner, two more that came due meanwhile. All ten actions must run
  once, with ten different runs, and none of the eight before that owner
  starts. The mixed ones have a third History in between, which takes over
  half way with Frontend still down, so that the starts are of both. The logs
  show the first five starts together and the others some 20ms later, with
  either owner; the test does not check that.

A History that starts while Frontend is down counts few attempts: new starts
were still at attempt 1 (Go) or 1 to 2 (Rust) after up to 20 seconds. This is
the first trap below, and the takeover works all the same.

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
| f4a7e842d | [52641586607](https://github.com/auenkr/temporal-rs/actions/runs/52641586607) | Several starts: Rust reaches the state of Go in each of about 9500 rows, with up to 29 waiting starts, 5 sent together and a full buffer |
| f6a9575a2 | [52647629970](https://github.com/auenkr/temporal-rs/actions/runs/52647629970) | `scheduler_update_handoff` with the four retry and two due scenarios: all passed with Go alone and in both directions. This is cf8d81f25 plus the namespace lookup of 94622d833 |
| a6fcb0eac | [52642204230](https://github.com/auenkr/temporal-rs/actions/runs/52642204230) | The same with Go alone, red: `scheduler_retry_limit_takeover` hit the backing off client that 94622d833 corrects. Rust did not run |
| a6fcb0eac | [52642233652](https://github.com/auenkr/temporal-rs/actions/runs/52642233652) | `scheduler_once` still passes |
| a6fcb0eac | [52642237945](https://github.com/auenkr/temporal-rs/actions/runs/52642237945) | `scheduler_recurring` still passes |
| a6fcb0eac | [52642243511](https://github.com/auenkr/temporal-rs/actions/runs/52642243511) | `scheduler_catchup` still passes, traced |
| cf8d81f25 | [52647634015](https://github.com/auenkr/temporal-rs/actions/runs/52647634015) | `scheduler_unlimited` still passes |
| 5f7d496a4 | [52638267518](https://github.com/auenkr/temporal-rs/actions/runs/52638267518) | CI: all evals combinations passed. `check` is red on formatting, since corrected, and on `nexus_cancel.rs`, which this work does not touch |
| cf8d81f25 | [52654980032](https://github.com/auenkr/temporal-rs/actions/runs/52654980032) | CI `check`: build and tests pass; formatting and Clippy are red only in `nexus_cancel.rs`. Clippy stops there, so `temporal-server` is not fully linted |
| 7b8e97f29 | [52657546248](https://github.com/auenkr/temporal-rs/actions/runs/52657546248) | `scheduler_ready_*`: eight ready starts with Go alone, Rust to Go, Go to Rust, Go to Rust to Go and Rust to Go to Rust, all passed. This is 3f2289cc3 without the retry scenarios |
| 3f2289cc3 | [52657550301](https://github.com/auenkr/temporal-rs/actions/runs/52657550301) | The whole `scheduler_update_handoff`: the four ready, two due and four retry scenarios passed with Go alone and with the handovers |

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
* A full buffer, more than ten ready starts and waits beyond a minute with
  several starts were compared in the replay only, not between live servers.
* Rust refuses a start of a limited schedule whose token is more than 2000
  behind the current one.
* A call cancelled by a stopping server is not recorded. The transfer task
  repeats it with the same attempt and request ID.
* Rust neither arms nor keeps Go's idle task, as before.
* Still refused: BUFFER and SKIP policies with a pending start, attempt 0 or
  -1, manual starts outside the chain fixtures, paused schedules, and an
  update, close or reverse migration while a start is pending.
