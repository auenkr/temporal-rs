# Why a pending SDK retry can start before its timer

Independent source audit of e2a816ccb, pinned Go 6f1263af4e13f70502187053004d4680d582e043. Scope is the non-eager workflow activities in [the SDK handoff](sdk-retry-history.md). Both arms keep Go Matching. No new CI, server edits or config changes. The SDK owner runs the live controls separately.

**Finding.** Both implementations can accept a still-valid original activity transfer after a retry clears its started state. The transfer carries the scheduled event ID and stamp but no attempt or retry deadline. Under the default unchanged stamp it can start attempt two before the retry timer fires. The retained evidence supports this mechanism but lacks the request clock needed to distinguish a new History dispatch from an old Matching delivery. There is no evidence here of a Rust-only deadline calculation defect.

## Retained timing evidence

[Gated artifact 18154264778](https://github.com/auenkr/temporal-rs/actions/runs/52546558764/artifacts/18154264778) was produced at 5de01ede9. In each arm compare released.json, the second element of start-<lane>.json and live/after-progress.json. The first element is the original schedule. The release file is written just before the channel closes, so these offsets include the file write. They are not RPC latencies.

| History | Release marker Unix ns | Failure start after marker | Timeout start after marker | Exhaust start after marker |
|---|---:|---:|---:|---:|
| Go → Rust | 1798556529960321764 | 2.693 ms | 15.352 ms | 8.013 ms |
| Rust → Go | 1798556598708532508 | 6.945 ms | 1.453 ms | 4.308 ms |

All six server starts cluster at poll release despite different future deadlines. The 45-second backoff starts when History processes the failure or timeout. The later heartbeat expirations explain why the timeout lanes have more backoff remaining at release.

The strongest extra evidence is grgg/05-history-go.log for run 2f104ce7-0879-4eb0-a271-d2ef2129a2d6, shard 1. All three entries say "Duplicate activity retry timer task", schedule-attempt 2, current attempt 3. Times are UTC on 2026-12-29. Logs have millisecond resolution.

| Scheduled event | SQL due | Go timer log |
|---|---|---|
| 5 | 15:03:53.703730225 | 15:03:53.705 |
| 6 | 15:03:57.688146243 | 15:03:57.690 |
| 7 | 15:03:57.688203689 | 15:03:57.690 |

At go/service/history/timer_queue_active_task_executor.go:578–593 that branch returns before AddActivityTask. These specific timer invocations could not have produced the early starts. The logs do not exclude another earlier invocation. Rust silently returns None on stale attempts. Absence of the equivalent log there has no diagnostic value. [Ungated artifact 18155475873](https://github.com/auenkr/temporal-rs/actions/runs/52544692544/artifacts/18155475873) at 6e0cad521 lacks the equivalent successful-start correlation and remains a failed observation.

## Source trace

Paths below use go/service/history and rust/crates/temporal-history/src as the respective History roots unless qualified.

1. **Persisting the deadline.** Go workflow/mutable_state_impl.go:7342–7374 computes now plus backoff and increments the attempt. workflow/activity.go:84–115 sets ScheduledTime and clears start state. workflow/task_generator.go:603–614 copies that time to ActivityRetryTimerTask.VisibilityTimestamp with event, attempt, version and stamp. Rust workflow/mutable_state/activities.rs:487–533 and workflow/activity.rs:39–78 do the same. The heartbeat details survive ordinary retry. In both languages a reset can explicitly clear them. Go workflow/activity.go:141–155 and Rust engine/continuation.rs:160–175 expose the future deadline in Describe for this scheduled, unpaused case. The SQL reader in evals/cmd/check-canary-sql/retry.go:40–55 verifies an unstarted second attempt and a future due time.
2. **Scheduled dispatch.** Go tasks/activity_retry_timer.go uses the scheduled key. queues/reader.go:514–529 defers submission until fire time plus one millisecond for storage precision. Rust tasks/mod.rs:382–386 and queues/service.rs:277–288 implement the same check. The executor-level stamp, pause, started, attempt and version checks in Go timer_queue_active_task_executor.go:542–637 and Rust engine/activity.rs:140–181 rely on queue timing. Rust's local is_due predicate does not compare wall time. Neither the one-millisecond adjustment nor a three-second heartbeat timeout explains a 35–39 second advance.
3. **Immediate dispatch.** Go workflow/task_generator.go:584–601 and tasks/activity_task.go:12–26 create an immediate transfer keyed by task ID. Rust workflow/mutable_state/tasks.rs:256–270 and tasks/mod.rs:382–395 agree. Neither carries the attempt. Ordinary retry clears StartedEventId and increments Stamp only when system.enableActivityRetryStampIncrement is enabled. Both default false (go/common/dynamicconfig/constants.go:275–279 and rust/crates/temporal-dynamicconfig/src/keys.rs:3547–3551). The canary uses evals/config/dynamicconfig.yaml with server defaults. Go transfer_queue_active_task_executor.go:278–336 checks stamp, pause, session, version and workflow state. Rust engine/activity.rs:101–137 also requires an empty start and equal version. Both permit the same unstarted, same-version retry in this fixture. Neither checks ScheduledTime against now.
4. **Why replacement matters.** Completion and durable queue retirement are separate. Both transfer checkpoints default to 30 seconds with jitter coefficient 0.15. Go queues/queue_immediate.go:107–121 and queues/queue_base.go:271–275 stop without a mandatory final checkpoint. Rust queues/service.rs:80–122 cancels processing. Go queues/queue_base.go:365–387 and Rust queues/queue.rs:182–205 range-delete before updating queue state. A fast graceful restart can therefore recover original work before its first checkpoint. Neither elapsed time nor a surviving SQL row proves a dispatch. Reader scopes, the physical row and Matching backlog matter independently.
5. **Starting the attempt.** Go api/recordactivitytaskstarted/api.go:142–175 and Rust engine/activity.rs:203–263 check duplicate starts and stamps without enforcing a future retry deadline. Go service/matching/matching_engine.go:4263–4266 distinguishes CurrentAttemptScheduledTime from ScheduledTime (the original event) and StartedTime. The correct offset uses server StartedTime minus persisted current-attempt ScheduledTime. Successful replay and correct heartbeat restoration do not establish correct delivery time.

## How to attribute a live winner

Use the instrumentation sites in [activity-dispatch.py](../../evals/scripts/activity-dispatch.py) and [the Rust fragment](../../rust/evals/activity-dispatch.rs). Go transfer_queue_task_executor_base.go:163 and timer_queue_active_task_executor.go:633 put the History task ID in the outgoing vector clock. Rust engine/activity.rs:89–96 does this for both paths. Go Matching preserves that clock at matching_engine.go:1037–1042 and sends it in RecordActivityTaskStarted at 4392–4397. Capture the **request** clock on a successful response. History assigns a new response clock for the start.

Join by arm, shard, run, scheduled event, request clock and stamp, with source and replacement process identity and timestamps. Require the attempt-one transfer, then identify the successful attempt-two request. A matching original transfer clock proves the work identity. A successor dispatch of the same ID before the start supports redelivery. If two copies overlap in Matching, the clock alone cannot identify the winning copy. Trace Matching enqueue and poll identity to distinguish them. A different clock joined to a retry timer requires checking that task's stored fire time and actual submission. Preserve unjoined starts as unresolved. [Earlier replication evidence](history-sync.md#dispatch-attribution) used a different topology.
The SDK owner launched [the separate trace matrix](https://github.com/auenkr/temporal-rs/actions/runs/52549414875) at c7f046712 with no restart, same-language restart and cross-language replacement. This audit uses only the earlier retained evidence. Keep the deadline verdict independent of the trace join and progress checks.
