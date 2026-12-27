# Worker-visible overdue retry acceptance

Source review at `661d572e` with Go `6f1263af`. Run 52071563936 leaves the retry unpolled. It cannot determine whether a worker could receive attempt two after the original ScheduleToClose deadline. No observed implementation divergence or reason to change production code yet.

For an ordinary unversioned activity, a late start is possible by inspection, not guaranteed:

- Go `service/history/timer_queue_active_task_executor.go:615` and Rust `engine/activity.rs:87` pass the activity's ScheduleToStart duration. Go Matching `service/matching/matching_engine.go:1027` computes expiry from **add time**, not first schedule time. In this fixture the retry can therefore have a fresh 48-second Matching lifetime even after the 50-second overall deadline.
- Matching calls RecordActivityTaskStarted before returning work (`matching_engine.go:1465,1573`). Go `service/history/api/recordactivitytaskstarted/api.go:127` and Rust `engine/activity.rs:181` check pending state, duplicate starts and stamp, but neither independently rejects this start by original wall-clock deadline. If timeout already removed the activity, Matching drops NotFound. If start commits first, the timeout can still commit before the worker receives its token. Enqueue order alone distinguishes neither case.

The missing observation is a raw public PollActivityTaskQueue response on the isolated queue with nonempty token, matching workflow/run/activity, attempt 2 and **server StartedTime after first schedule + budget**. A late response timestamp alone is insufficient. Correlate with attempt-2 ActivityTaskStarted and terminal timeout after Go takeover; retry starts can be transient until timeout (`mutable_state_impl.go:5121`). A persisted start without a returned token is not proof of worker delivery. A token does not establish that completion would be accepted.

## Isolated `overdue_poll` pair

Coordinator confirmed original expiration control run `52070429641` passed at `3dd7270e5e54da359feb993cddeccfe076e3c666`. Neither the original nor combined controls establish public delivery.

Coordinator confirmed rerun `52074020894` passed at `9cae36a66f3f5cfc09a5edec589c054b23903d75`.

- All-Go: `outcome=no-start-observed durable=false poll-start=<nil>`.
- Rust History with Go peers: `outcome=no-start-observed durable=false poll-start=<nil>`.

Neither observation showed worker delivery or a durable second start in that run. This does not prove that the race is impossible, that Matching never received a dispatch or that a particular timer ran first.

Coordinator confirmed combined run `52071563936` passed at `661d572e27d3502b94f74b29798db2ce8f425629`. Isolated run `52072123177`, job `161009163842` at `a6547483`, failed before producing any outcome: `poll inconclusive during shutdown: context canceled`. Neither side has delivery evidence from that job. The fixture canceled an outstanding SDK poll after three seconds, shorter than Matching's default one-minute poll. The returned cancellation did not match either accepted error check; its concrete type was not logged.

Reuse the stopped-History persistence checks. With one Matching read/write partition on both sides, register a distinct public poller after both deadlines and require its identity in DescribeTaskQueue before restarting the original binary. Only this fixture sets Matching long polls to five seconds. Continue polling until delivery or a successful empty poll begun after terminal history and state checks. Drain the current call before issuing that final poll. Cancellation is cleanup only; transport errors, nil responses or exceeding the 30-second observation budget remain inconclusive failures before classification. Do not heartbeat or complete the attempt.

- `late-delivery`: decode the token and verify namespace, workflow, run, event, activity ID/type and attempt. Require the matching public response and server StartedTime strictly after the original deadline, identical to the durable attempt-two start timestamp.
- `durable-only`: the terminal history materializes attempt two but no token was observed within the window. This does not establish rejection.
- `no-start-observed`: no token or durable second start. This does not say whether Matching received a dispatch.

Fail delivery without a matching durable start. Independently check the timeout linkage, original failure, next workflow task, cleared pending activity and byte-equivalent protobuf semantics on Go takeover. Diff only invariant records; report each leg’s outcome separately in the Actions summary. A pass without `late-delivery` does not prove worker acceptance. A deterministic winner would require controlling the timeout commit relative to start on both sides; there is no such barrier.
