# Deleted workflow Describe errors in History PEERS

Frozen `04467fbd5` PEERS `52186338476` artifact `18006338130` retains two Go-only and two Rust-only Frontend `DescribeWorkflowExecution` rows in `queue_executors`. Each says `Unknown` and contains the same missing-execution text with a different workflow and run ID pair. Go History log `baseline-logs/02-history-go.log` identifies both exact pairs (workflow prefixes `2355ad17`, `f3f3b41b`) in successful delete scenarios. The Rust messages (`862fd5be`, `b234346c`) lack a corresponding request ID capture in the retained service logs. The two cases execute concurrently. Order does not identify which was running. Neither original trace preserved gRPC details.

## Focused confirmation

Actions `52192242689`, job `161394472775`, artifact `18008723933` passed at `bcdc4f25de7401f51ea2b667d652bc4021ea558e` on `wip/m6-missing-peers`. Only evaluation files changed relative to `04467fbd5`. Pinned Go `6f1263af4e13f70502187053004d4680d582e043`, one `queue_executors` iteration with `history_trace=true`, only History swapped. `history-peers/{go,rust}` contains the original observation fields plus the focused request and status fields in `calls.jsonl`, per-run SDK JSON, `running-true` and `running-false` run IDs and listener proofs.

| History | State when deleted | Workflow prefix | Run prefix |
| --- | --- | --- | --- |
| Go | closed | 5047a6f7 | 01a2ba03-b2c6 |
| Go | running | 8652d495 | 01a2ba03-b2c8 |
| Rust | closed | c70dd418 | 494fb776 |
| Rust | running | de1b7e05 | c7636320 |

Each pair had one successful delete and one missing Describe on `127.0.0.1:7234`. The check joins the namespace UUID, workflow and run across both requests and verifies the namespace name and execution against the SDK fixture. Both deletion cases require zero remaining visibility rows. Each gRPC finish returned code 5 (`NotFound`) with exactly one `type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure` and empty payload. `serviceerror.ToStatus` on the History client error and SDK error preserved that status, detail and literal message. The expected message was built independently for each request as `workflow execution not found for workflow ID "<workflow>" and run ID "<run>"`. Only the two substituted IDs differ across these four messages.

Pinned `go/common/rpc/grpc.go` calls `serviceerrors.FromStatus` in `errorInterceptor` before the outer peer wrapper returns. `status.Code` on that typed `*serviceerror.NotFound` yields `Unknown` in all four observations. `grpc.OnFinish` captures the pre-conversion status. The Go Frontend passes the error through. Go persistence uses `%q` and Rust uses debug string quoting. These UUIDs exercise ordinary quoted strings only.

No service correction indicated. Preserve strict `52189118720` at 70 successful, two rejection-only and seven unobserved methods with all eight unmatched rows. No UUID normalization, reclassification or retroactive attribution of focused details to the frozen runs. The focused overlay and checker run only for traced `queue_executors`, independently of the strict `all` report.

## Retained archive regression

`history-missing-regression.yml` run `52194688563`, job `161402276323`, passed on `c6850c07c89ceae9cf1659266c2669764b9cb978`. It verified the successful first attempt of `evals.yml` run `52192242689` on `bcdc4f25d` and its artifact `18008723933` against the API and downloaded ZIP SHA256 `d20e18d726c5446583300f2f33ff6d6b76a818630c146fcb12407fbc79920cb3`. The replay requires this retained archive to remain available. It does not start services.

The same comparison function checks the live focused fixture and the archived observations. It joins delete and Describe identities with the SDK fixture and checks the literal message for each request. It independently requires raw `Unknown`, gRPC finish code 5, converted code 5 and SDK `NotFound` with the exact empty `NotFoundFailure` detail. Substituting the correct semantic code into the raw field fails.

All four original cases passed. Each rejected 20 single-field mutations on in-memory copies, 80 total. Controls swap real workflow IDs, run IDs and messages between executions, change namespace identity, alter raw, wire, converted or SDK codes, and remove or corrupt details including their payload. Output `missing-workflow-regression` artifact `18009952408` contains `missing-regression.json` with producer and validator revisions, accepted observations and rejected replacements. This covers the original focused capture only. The strict inventory and its raw observations remain unchanged.
