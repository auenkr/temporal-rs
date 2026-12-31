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
