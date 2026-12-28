# Separating watcher retry policy from Matching pickup

Actions `52187204433` at `1a7a259185dbaf94bc63444738aba9c523d524c5` **failed**. All three Go controls passed and all three candidate lanes missed the original 30s deadline. All six eventually drained in order. The earlier four misses in `scheduler-watcher-deadlines.md` also stand. That comparison lacked the retry schedule and Matching timestamps, so this single targeted run added passive observations to the same long-outage eval overlay. No additional requests, waits, policy changes or service patches.

## Exactly one second of policy

Pinned Go `6f1263af4` sets WatchWorkflow's initial interval to 1s and maximum to 30s in `service/worker/scheduler/workflow.go` (`startLongPollWatcher`). The original scheduled event reported `initial=1s` in every lane. All six event 19 starts were attempt two after a heartbeat timeout. There is no application delay override for that timeout. Go `common/backoff/retry.go` and Rust `temporal-common/src/backoff.rs` compute initial × coefficient^(attempt − 1) using the failed attempt, 1. The exponent is zero. Go `MutableStateImpl.RetryActivity` and Rust `workflow/mutable_state/activities.rs` (`retry_activity`) set the next scheduled time to the processing clock plus this interval. The policy therefore contributes exactly 1000ms, beginning when History handles the timeout.

## One clock per disposable runner

Use `temporal_*-watcher.txt` for D (last persisted heartbeat + 65s), W (strict wait start), R (history start of attempt two), T (target two start) and the original verdict. In `01-matching-go.log` select `watcher-pickup` event 19 attempt 2 with `started` equal to R down to the nanosecond. S is `CurrentAttemptScheduledTime` from History's `ai.ScheduledTime` and P is the instant before Matching calls RecordActivityTaskStarted. M is `received` at AddActivityTask entry for the successful synchronous match on the same workflow run and event between S and P. Use embedded times since the add log prints on return. Earlier adds, including errors during Rust → Go host loss, precede S and are excluded. All six selected adds had `sync=true` and no error.

The inferred timeout processing clock is S − 1000ms. The first five duration columns sum to R − D before rounding. The last column uses T − W in seconds, separately from the server intervals in milliseconds.

| Artifact suffix | History | Before policy (S − 1s − D) | Policy | Eligible to Matching (M − S) | Matching (P − M) | Record start (R − P) | Total R − D | Strict wait (s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| go-to-rust | Go → Go | 996.843 | 1000 | 1.812 | 0.124 | 1.516 | 2000.295 | 28.805 pass |
| go-to-rust | Go → Rust | 659.785 | 1000 | 3.091 | 0.142 | 1.882 | 1664.900 | **33.939 fail** |
| rust-to-go | Go → Go | 996.704 | 1000 | 2.907 | 0.122 | 1.422 | 2001.155 | 28.570 pass |
| rust-to-go | Rust → Go | 998.806 | 1000 | 2.914 | 0.112 | 0.333 | 2002.166 | **32.317 fail** |
| rust-to-rust | Go → Go | 998.625 | 1000 | 3.279 | 0.109 | 1.148 | 2003.161 | 28.247 pass |
| rust-to-rust | Rust → Rust | 923.952 | 1000 | 3.309 | 0.113 | 1.348 | 1928.722 | **30.955 fail** |

## Interpretation and limits

The largest non-policy component precedes retry scheduling. It was 996.7–998.8ms for Go recoveries and 659.8 or 924.0ms for Rust. Once eligible the entire path to recorded start took 3.36–5.12ms, including 0.109–0.142ms inside Matching before the record call. The latter call's response and commit can finish after R. The pre-policy interval includes timer processing and mutable-state access. M − S includes retry timer dispatch and RPC transit. Neither interval measures a pure timer callback.

A possible source of the pre-policy interval is heartbeat timer regeneration. Attempt one started 4–7ms before the persisted heartbeat. An original timer can wake before the updated deadline, clear the heartbeat timer mask and require a new task. Both shard key managers can advance their minimum scheduled time with a default 1s `TimerProcessorMaxTimeShift` and move a newly generated timer behind that cursor (`go/service/history/shard/task_key_manager.go`, `task_key_generator.go`, Rust `shard/keys.rs`). This is a conditional queue rule. No per-task visibility key or cursor was captured here, so attributing the full interval to that rule would require further evidence.

The candidate strict windows had 32.242s, 30.291s and 29.007s remaining to D at W respectively. Even instantaneous timeout handling plus the required second would already exceed each 30s window. Keep the failures and the original timing anchors. This sample gives no reason to change Matching, shorten the policy or extend the deadline.

The [follow-up cursor trace](scheduler-watcher-cursor.md) observed timer
regeneration in all six new comparisons. It cannot recover cursor positions
for the earlier run or identify which operation advanced each cursor.
