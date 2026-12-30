# Short HTTP deadlines on history reads and workflow queries

Use the [deadline comparison](frontend-gateway-deadlines.md) with
GATEWAY_HISTORY_SHORT=true on disposable Actions PostgreSQL. The two
Frontend swap directions exercise each implementation as the successor
once per fixed History implementation. Matching stays Go. The application
worker for query recovery is distinct from the stopped system Worker.

## Below the one-second History buffer

For Grpc-Timeout values 250m and 750m, request a fresh full snapshot,
fresh close-only snapshot, saved full poll and saved close-only poll on
the same open run. Pinned History reserves a second of the client deadline
for response processing. Both values leave no waiting budget. Require
HTTP 200 within 200 ms. Compare the fresh full snapshot to the two-event
SDK prefix. The other three reads should be empty. Only saved polls
may carry a continuation. Replay those tokens after closure against the
exact SDK suffix, independently of the original saved cursors.

## Blocking QueryWorkflow

Start a separate workflow with a unique task queue and a one-minute
execution timeout. No application worker polls the queue during the
two POST requests to /api/v1/namespaces/{namespace}/workflows/{id}/query/state.
Each request specifies the run ID in its JSON body. Use the same two
short Grpc-Timeout headers and an independent eight-second local bound.
Require HTTP 504, code 4 and a nonempty message, then compare the status,
code and exact message with the pinned all-Go response. The comparison
excludes formatting and elapsed time.

After both requests expire, start the application worker on that
same queue. Require the SDK query to return "ready" and two successful
HTTP queries to return the same payload, first without a timeout header
and then with 2500m. Finally signal that same workflow and require the
SDK completion result "done". This checks recovery without relying on a
new workflow or a new Frontend.

## Initial comparison

[Actions 52645334170](https://github.com/auenkr/temporal-rs/actions/runs/52645334170)
at d3060b51d failed the strict query message comparison.
[Artifact 18196424731](https://github.com/auenkr/temporal-rs/actions/runs/52645334170/artifacts/18196424731)
contains the traces, reports and extracted query observations. The 32
short history reads all returned HTTP 200 in 0–5 ms. Their replay
checks passed. All eight queries returned HTTP 504 and code 4 at
250–252 ms or 751–752 ms. All four application workers recovered the
same run and completed it.

The Rust Frontend with Go History returned "context deadline exceeded"
at 250 ms. The other seven results including both pinned all-Go cases
returned "query timed out before a worker could process it". The Rust
Frontend handler already maps upstream query deadlines to that message.
The public HTTP timer could expire first and generate the generic message.
