# History client deadlines and cancellation

## Procedure

Use the [four-arm history poll fixture](frontend-gateway-poll-history.md)
with GATEWAY_HISTORY_DEADLINES=true in addition to its three opt-ins.
Keep the four-second history-mutable-poll profile and separate disposable
Actions databases. The deadline checks run through the successor Frontend
before sending the seven signals. Each History implementation therefore
serves one run through Go and one through Rust.

Exercise three blocking reads on the same quiet workflow. Two use the
pre-swap full and close-only tokens with waitNewEvent=true. The third is
a fresh close-only read with the flag omitted. A fresh full read supplies
the immediately available two-event reference.

* The HTTP client has a 750 ms local deadline with no timeout header.
  Require context.DeadlineExceeded and no page. Independently cancel an
  HTTP read after observing WroteRequest and 200 ms without completion.
  Require context.Canceled and no page.
* Cancel a Go SDK WorkflowService request 200 ms after observing an
  outgoing gRPC payload on its context. Require a canceled result.
  These checks establish client-visible cancellation. They do not measure
  when server-side subscriptions are released.
* Give a new SDK read a 2500 ms context deadline. Separately send
  Grpc-Timeout: 2500m on HTTP with a seven-second local safety bound.
  Record response times independently. The pinned History implementation
  reserves one second for returning the result. An honored deadline
  should therefore yield an idle response after about 1500 ms.
* Validate empty blocking responses and continuation presence for saved
  polls only. Verify fresh full responses against the initial SDK prefix.
  Keep the four returned cursors per arm for replay after closure.
  The ordinary signal and closure checks continue from the original
  cursors. Each additional replay must return the exact SDK suffix
  (eight events) or close event (one), with no further continuation.

The timing comparison intentionally records an HTTP response beyond the
advertised deadline when the server ignores the header. The local client
deadline, explicit cancellation, payload checks and replay assertions
remain independent of this observation.

## SDK cancellation assertion

[Initial run 52637932202](https://github.com/auenkr/temporal-rs/actions/runs/52637932202)
at dfd4c8c62 stopped in each arm at the first SDK cancellation check.
[Artifact 18195260309](https://github.com/auenkr/temporal-rs/actions/runs/52637932202/artifacts/18195260309)
retains the failure. The raw gRPC status helper did not classify the
SDK's "context canceled" result. Use serviceerror.ToStatus to inspect
Temporal service errors and still require codes.Canceled. The correction
logs the concrete result type and converted status. No server settings
changed between runs.

## Pre-fix results

[Actions 52639413714](https://github.com/auenkr/temporal-rs/actions/runs/52639413714)
at 3f83e496f passed the response and interruption checks.
[Artifact 18196206520](https://github.com/auenkr/temporal-rs/actions/runs/52639413714/artifacts/18196206520)
contains four traces and reports. All SDK cancellation errors were
*serviceerror.Canceled. All 36 local interruption checks and 16 terminal
cursor replays passed. Subsequent reads matched the ten-event SDK
history, including the seven signals and one termination.

The three values per column below are elapsed milliseconds for saved
full, saved close-only and fresh close-only reads with 2500 ms deadlines.

| History | Successor Frontend | SDK | HTTP Grpc-Timeout |
| --- | --- | --- | --- |
| Go | Rust | 1504 / 1503 / 1504 | 4007 / 4006 / 4006 |
| Go | Go | 1501 / 1502 / 1501 | 1501 / 1501 / 1502 |
| Rust | Rust | 1505 / 1505 / 1505 | 4008 / 4008 / 4008 |
| Rust | Go | 1504 / 1502 / 1502 | 1503 / 1503 / 1504 |

Fresh full reads returned the two expected events in 2–7 ms. Only Rust
Frontend HTTP blocked for the entire History timeout. The diagnostic
recorded that difference independently of the payload and replay gates.
