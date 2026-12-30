# Query answers submitted after HTTP expiry

Enable GATEWAY_QUERY_STALL=true alongside the [short deadline checks](frontend-gateway-short-timeout.md)
on disposable Actions. Both Frontend swap directions use fixed Go or Rust
History and Go Matching. The worker uses a fresh queue and run per combination.
An SDK query first confirms readiness. The read-only handler records entry
and waits on a barrier while the HTTP caller receives its response. A worker
client interceptor records the actual RespondQueryTaskCompleted result for
the distinct answer. Recovery requires "ready" through both SDK and HTTP
after each late response and the same execution finishing with "done".

## Original divergence

[Run 52653284848](https://github.com/auenkr/temporal-rs/actions/runs/52653284848)
at 6ebf144f8 retained [artifact 18201900136](https://github.com/auenkr/temporal-rs/actions/runs/52653284848/artifacts/18201900136).
Handler entry took 0–9 ms. All eight HTTP queries returned 504 in
250–252 or 750–752 ms with the pinned compact body
`{"code":4,"message":"query timed out before a worker could process it"}`.
The message does not establish whether the worker started. After another
250 ms, Go History accepted four of four answers through either Frontend.
Rust History rejected all four with NotFound "query task not found, or already expired".
All eight recovery checks and all four workflow completions succeeded.
The initial test incorrectly expected rejection everywhere. Commit 62b2d1b9c
corrects that expectation to match the Go control.

Pinned go/service/history/api/queryworkflow/api.go resets the non-session
sticky dispatch context with rpc.ResetContextTimeout, which copies values
onto a fresh background context. The inline Rust future was dropped on
caller cancellation. Commit 2e86a7e12 moves only the timed sticky Matching
request into a task with the original headers and its own timeout. A caller
that stays connected awaits the same result. Session-bound and normal
requests stay tied to the caller. No workflow lease moves into the task.

## Expanded verification

[Run 52655035402](https://github.com/auenkr/temporal-rs/actions/runs/52655035402)
at 80e0bf8d6 passed all four service comparisons and failed only rustfmt.
[Artifact 18202375815](https://github.com/auenkr/temporal-rs/actions/runs/52655035402/artifacts/18202375815)
contains the individual traces. The worker configured a two-second sticky
schedule-to-start timeout. All 16 handlers entered in 1–7 ms. All HTTP
responses retained the exact 504 body above at 250–252 or 750–752 ms.

- Eight sticky answers released at 500–502 or 1001–1002 ms succeeded.
- Four sticky answers released at 2502–2503 ms returned the expired-task
  NotFound error. This bounds observed waiter cleanup at that sample.
- After explicit ResetStickyTaskQueue, all four normal answers released at
  1000–1002 ms returned the same NotFound error.
- Replaying each captured completion on an independent SDK connection
  returned NotFound in all 16 cases. All 16 SDK and HTTP recovery pairs
  passed and all four runs completed.

Times are measured from HTTP initiation. Release records when the handler
can return, before the SDK sends the answer. The probe does not measure
exact cleanup time, check persisted sticky queue metadata after timeout,
exercise bound sessions or compare Rust Matching.

Commit 79233c4d9 applied only the runner's formatting diff.
[Formatting run 52656693712](https://github.com/auenkr/temporal-rs/actions/runs/52656693712)
passed without repeating the service run.
