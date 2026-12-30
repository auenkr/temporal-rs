# Activity heartbeat RPC retry timing

## Outage evidence

[Original failure](https://github.com/auenkr/temporal-rs/actions/runs/52642395287/job/162941906724) at b318dd213 retained page 1 (two successes) after the Frontend crash. The Rust source Worker failed before the Rust replacement started. The missing final heartbeat remains unexplained because that run did not retain the client RPC outcome.

[Diagnostic run](https://github.com/auenkr/temporal-rs/actions/runs/52666953847/job/162994834454) at 45fe95eef retained [the trace](https://github.com/auenkr/temporal-rs/actions/runs/52666953847/artifacts/18208350134). Both source Workers had a buffered heartbeat at failure. The final heartbeat encountered five Unavailable results, three after independent health and membership checks passed. The sixth attempt succeeded before the failure report. The two replacements both resumed from page 3, repeated two of eight operations with unchanged request IDs, and finished all eleven targets without errors.

| Replacement | Fetch failed after crash | Frontend ready after crash | Test Describe after readiness | Final heartbeat OK after readiness | RPC budget left |
| --- | ---: | ---: | ---: | ---: | ---: |
| Go | 9.942 s | 10.202 s | 3.719 s | 6.574 s | 3.125 s |
| Rust | 9.927 s | 10.185 s | 5.219 s | 6.237 s | 3.486 s |

These are observations from the original retry policy. Worker transport errors persisted after independent probes succeeded. The RPC trace does not establish when the underlying TCP connection became usable. The diagnostic branch instruments the old call_within path. A future trace of the changed code must also instrument the new heartbeat helper.

## Pinned SDK policy

SDK Go v1.51.0 [internalHeartBeat and recordActivityHeartbeat](https://github.com/temporalio/sdk-go/blob/v1.51.0/internal/internal_task_handlers.go) use an outer context of at least one second and a nested default RPC limit of ten seconds. [The dynamic retry policy](https://github.com/temporalio/sdk-go/blob/v1.51.0/internal/internal_retry.go) derives its maximum delay from the outer deadline before the shorter RPC timeout is applied. The cap is one tenth of that budget, floored at 200 ms. [The interceptor](https://github.com/temporalio/sdk-go/blob/v1.51.0/internal/common/retry/interceptor.go) starts with 200 ms multiplied by two, doubles each delay and caps before applying 20 percent jitter.

Rust now uses this policy only for activity heartbeats, including the final buffered send. Ordinary RPCs and public repeat_within callers keep the 200 ms first delay and six-second cap. The implementation uses the nominal throttle interval and ignores sub-millisecond SDK setup overhead. It does not extend the deadline or force a last retry. A 60-second heartbeat timeout yields a 48-second throttle and 4.8-second cap. Depending on jitter and transport latency, the ten-second RPC budget can still expire. This change does not guarantee delivery after a real outage.

## Short throttle regression

The paired activity fails after buffering checkpoint 2. The test service accepts checkpoint 1 and refuses the first five sends of checkpoint 2 with Unavailable. With a five-second heartbeat timeout the four-second throttle produces a 400 ms backoff cap. The sixth send can fit before the deadline. The old policy's first five delays total at least 4.96 seconds with jitter. A separate paused-clock test requires ordinary calls to retain exactly five sends and expire at four seconds. These are scripted RPC refusals on a live test service, separate from the real Frontend crash.

## Verification

[Actions job 163216854269](https://github.com/auenkr/temporal-rs/actions/runs/52735895052/job/163216854269) at 20f29731b ran the same Rust test against the original activity and RPC files from a16b5b637 and the changed files. The original failed as expected in 4.09 seconds. It reported the activity failure after five refusals without storing checkpoint 2. Both pinned Go and corrected Rust stored checkpoint 2 on send six before reporting failure. All 14 compared SDK sequences matched, nine Rust integration tests and four RPC tests passed, and formatting passed. The existing stop-held race remains excluded from sequence equality.

Use the net delta from a16b5b637. The final workflow removes the one-time original-source control and retains the regression, RPC checks and manual heartbeat_only option. The original crash was not rerun. The focused result establishes the short-throttle policy discrepancy only.
