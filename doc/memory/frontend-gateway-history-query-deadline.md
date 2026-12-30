# History QueryWorkflow deadline on the wire

[Release proof 52667354109](https://github.com/auenkr/temporal-rs/actions/runs/52667354109)
returned HTTP 499, code 1, "Timeout expired" at 251 ms in Go Frontend with
Rust History. This was the unpolled query fixture. No application worker
was serving its queue yet. Go Frontend maps a deadline error to code 4
with "query timed out before a worker could process it". A cancellation
passes through.

## Isolating the server clock

The [short deadline comparison](frontend-gateway-short-timeout.md) also
sends four unary HTTP/2 requests directly to the disposable History
listener at 127.0.0.1:7234 for the same run, alternating 250m and 750m.
The observer allows four seconds so it can read the peer response after
the advertised timeout. Ordinary gRPC clients race this response with
their own timer. The observer checks the status in headers or trailers,
message, empty error body and elapsed time. The application worker still
has to recover and complete the same execution. Public HTTP status, code
and compact body checks stay strict, with errors collected through recovery.

[Probe 52735385982](https://github.com/auenkr/temporal-rs/actions/runs/52735385982)
at 3bfa98b01 retained [artifact 18234863409](https://github.com/auenkr/temporal-rs/actions/runs/52735385982/artifacts/18234863409).
Rust History sent explicit grpc-status 1 with "Timeout expired" on all
eight direct probes. The Go Frontend reproduced HTTP 499 at 751 ms.
The initial observer stopped at the first HTTP/2 CANCEL reset in each Go
History arm. Pinned [grpc-go v1.83.2](https://github.com/grpc/grpc-go/blob/v1.83.2/internal/transport/http2_server.go)
closes the stream with ErrCodeCancel when its timer fires. The Go-only
control recognizes that transport reset inside the measured deadline
window. Neither implementation may return a grpc-status 1 response.

## Scope

Commit 542414be4 arms a monotonic timer in Service::call at the exact
History QueryWorkflow path, before tonic starts its outer timer. It uses
the advertised budget with no early margin. The handler gets polled first.
Only local expiry generates grpc-status 4 with "context deadline exceeded".
An upstream cancellation, including one with the same text, passes through.
Other methods and requests without a valid timeout use the original future.
No change to pinned Go, HTTP status translation or query dispatch policy.

## Release verification

[Run 52739283283](https://github.com/auenkr/temporal-rs/actions/runs/52739283283)
at aead92a34 passed the four-arm comparison, executable hash checks and
the focused Rust test for local expiry, cancellation and route isolation.
[Artifact 18237776538](https://github.com/auenkr/temporal-rs/actions/runs/52739283283/artifacts/18237776538)
retains the traces. The pinned Go tools were a verified hit. Rust was
built on a cache miss. Go History reset all eight direct streams at
250–251 or 750–751 ms. Rust History returned code 4 on all eight at
251–252 or 751 ms. All 32 unpolled gateway calls returned HTTP 504 and
the exact pinned code 4 query body. All four executions recovered and
finished. The different direct transport outcomes remain observable to
a raw HTTP/2 observer. The compatibility claim is for the gateway and
these two advertised timeouts.

Only rustfmt failed in that run. Commit 64324cb26 changed line wrapping
in the test. [Formatting run 52743460273](https://github.com/auenkr/temporal-rs/actions/runs/52743460273)
passed. Temporary triggers were removed. No full CI was requested.
