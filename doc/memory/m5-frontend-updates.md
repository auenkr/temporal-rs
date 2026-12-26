# Frontend workflow updates, queries and cancellation

Base `e4a77e11c`, Go `6f1263af4e13f70502187053004d4680d582e043`.
Use `EVALS_SCENARIO=frontend_updates`. Actions `evals.yml` 51993270171
passed at `b0ff53c71a9fb3179a09809b0cfcf730bcf23c1a` with frontend=rust,
history=go, matching=go, worker=go, iterations=1. This selector exits the
matrix after the isolated Frontend swap. Both runs use the ordinary SDK
worker on the eval queue. The two databases are independent.

Actions `frontend-trace.yml` 51993308605 passed at
`5bd40c4e579dd07041cb5eac5275e75ef7b4bda7` with scenario=frontend_updates,
strict=false (focused inventory, not full service coverage). The M5 overlay
at `599b071fb` recorded these completions to 127.0.0.1:7233 on **each** side:

| RPC | OK | InvalidArgument | PermissionDenied |
| --- | ---: | ---: | ---: |
| UpdateWorkflowExecution | 4 | 4 | 1 |
| PollWorkflowExecutionUpdate | 1 | 1 | 0 |
| ExecuteMultiOperation | 2 | 5 | 0 |
| QueryWorkflow | 2 | 3 | 0 |
| RequestCancelWorkflowExecution | 1 | 2 | 0 |

The selector compares the 16 raw gRPC errors as `google.rpc.Status`
messages, including ordered per-operation failures, embedded aborted details,
the admitted-stage permission detail and UTF-8 byte length validation. Go
requires the nested Start namespace even with a valid outer namespace
(initial fixture failure 51992216022); an omitted nested Update namespace
works. The paired valid request defaults to completed, returns the same run
and value on retry and records one completion event. Standalone checks cover
repeated IDs, validator rejection as an OK RPC with a failed outcome, polling
after close, queries before and after close, and cancellation with cleanup.

No mismatch was demonstrated, so no production change. This does not test
query timeout races, dynamic policy toggles, failover, or callback delivery.
