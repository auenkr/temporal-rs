# Frontend QueryWorkflow cancellation at the deadline

At Go 6f1263af4e13, service/frontend/workflow_handler.go uses
common.IsContextDeadlineExceededErr on the History error. It never
consults the clock after receiving a cancellation. Rust used to turn
any cancellation observed after expiry into the worker timeout message.
The RPC client already maps a local tonic TimeoutExpired source to
DeadlineExceeded in temporal-rpc/src/client.rs. Preserve the returned
status for other errors, including a peer sending “Timeout expired”.

Frontend query error parity copies the Go test into the pinned Frontend
suite on the runner. Both handlers receive an expired caller deadline
and injected History errors. Two cancellations retain their messages
and a deadline error gets the public worker timeout message. These tests
isolate handler classification from the network race. Live transport
coverage is described in [History deadlines](frontend-gateway-history-query-deadline.md).
The [newer sticky assignment guard](frontend-gateway-sticky-reassignment.md)
is independent and remains in place.

[Actions 52930136285](https://github.com/auenkr/temporal-rs/actions/runs/52930136285)
passed at 9eee6bede. The Go suite ran TestQueryHistoryErrorAtDeadline,
all six Rust query module tests passed and both formatting checks passed.

## Live Frontends

The Live Frontend query cancellation workflow sets GATEWAY_QUERY_PEER
on isolated Actions databases. It checks the Frontend executable and
starts with pinned Go History and Matching. A direct public gRPC call
is cancelled only after the SDK Worker enters its query handler. The
client's Canceled status alone says nothing about server cleanup. Hold
the answer for another 350 ms and inspect RespondQueryTaskCompleted
and its replay through a separate client. The first sticky answer is
still inside its independent two-second dispatch window. The normal
case follows an explicit sticky reset. Existing HTTP deadline controls
run on the same execution, including a reply after sticky expiry.

After the Worker completes, the eval stops the disposable History
process and briefly takes its loopback address with a gRPC test peer.
This stage relies on the Frontend retaining its History ring entry.
The peer checks the workflow, run, namespace ID presence and query type,
then holds each request for 100 ms before sending a selected error.
The HTTP caller advertises four seconds so the returned status can be
observed independently of its timer. Only the handler tests force an
already expired clock. This fixture does not race a newer sticky
assignment or exercise Rust History.

[First live run](https://github.com/auenkr/temporal-rs/actions/runs/52931039264)
passed both real Worker arms and all three Rust peer responses. Go
Frontend dialed between process exit and listener startup and reported
503 connection refused before the peer saw a request. Commit f64e7c3b5
adds a separate readiness exchange. Only HTTP 503 with code 14 can be
retried during setup, bounded by six seconds. An exact InvalidArgument
sentinel proves the route before the three measured calls, each made
once.

[Live comparison 52932127233](https://github.com/auenkr/temporal-rs/actions/runs/52932127233)
passed at f64e7c3b5. Both Frontends preserved “peer cancelled” and
“Timeout expired” as HTTP 499 code 1. Both translated DeadlineExceeded
to HTTP 504 code 4 with the public worker timeout message. At 350 ms
after caller cancellation both sticky replies succeeded and both normal
replies returned NotFound. All eight HTTP deadline controls returned
504 within 3 ms of the advertised time. All twelve duplicate submissions
returned NotFound. Both workflows recovered and completed. No further
Frontend change was indicated.
