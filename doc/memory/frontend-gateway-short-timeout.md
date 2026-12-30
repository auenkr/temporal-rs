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
eight POST requests to /api/v1/namespaces/{namespace}/workflows/{id}/query/state.
Each request specifies the run ID in its JSON body. Use the same two
short Grpc-Timeout headers and an independent eight-second local bound.
Alternate the deadlines four times each. Require HTTP 504, code 4 and
the exact compact JSON body from pinned Go on every attempt. Defer
reporting a body mismatch until after recovery so that both outcomes
are visible. The first comparison used one attempt per deadline.

After all requests expire, start the application worker on that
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

## Repeated comparison and scope

[Actions 52648469105](https://github.com/auenkr/temporal-rs/actions/runs/52648469105)
at 8476feeb1 retained [artifact 18199616955](https://github.com/auenkr/temporal-rs/actions/runs/52648469105/artifacts/18199616955).
All 32 responses were HTTP 504 with code 4. All 16 Go Frontend calls returned
`{"code":4,"message":"query timed out before a worker could process it"}`.
Rust returned the generic deadline message on eight of 16 calls, twice
per deadline with each History implementation. All four recovery checks
passed before the comparison failed.

Commit 9a06175a2 changes only local HTTP deadline expiry for the exact
WorkflowService QueryWorkflow method. It uses the same message as the
pinned Go handler and the Rust query handler. Errors returned by the
upstream service still pass through. Other methods retain their generic
local expiry message. This test covers one unpolled queue per combination
at two deadlines. It does not exercise an application query handler
that starts processing and then stalls.

## Verification after the fix

[Actions 52650918277](https://github.com/auenkr/temporal-rs/actions/runs/52650918277)
at 1d8f7a570 passed all four Frontend and History combinations.
[Artifact 18199253578](https://github.com/auenkr/temporal-rs/actions/runs/52650918277/artifacts/18199253578)
retains the traces and comparisons. All 32 query responses matched the
pinned status, code and compact body. The 16 shorter calls took 250–253 ms
and the 16 longer calls took 750–752 ms. All four workflows recovered on
their original run and completed. The 32 short History reads returned
HTTP 200 in 1–7 ms. Cursor replay, cancellation, malformed headers,
host restrictions and runner formatting checks passed.
