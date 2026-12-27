# Four previously forwarded-only History methods

M2 base `wip/m2-reverse-guards` at `a844d2a07`; pinned Go `6f1263af4e13f70502187053004d4680d582e043`. This is supplemental evidence, not a rewrite of the frozen M5 tally. Go Frontend, Matching and Worker stay fixed. The harness uses separate PostgreSQL databases for each scenario and side, validates process executables and ordered takeovers, and sends the four RPCs directly to History on `127.0.0.1:7234` with gRPC retries disabled. The server used by a given call is determined by its position relative to the takeover lines, not just the leg label.

## Ownership and corrections

Reused the earlier fixtures rather than creating competing cases. Direct reset `0d440cbd4` passed run `52065706648`; workflow pause/unpause `23d75b815` passed `52065307340`. Task failure `e07d5245e` stopped in the Go control of `52063805896`: public history exposes the transient scheduled event and, once started, its start event. It is not the four-event durable prefix alone. The combined fixture checks both representations separately. Rust's failure handler now uses pinned Go's `error deserializing task token` for protobuf decode failure only. The invalid namespace/workflow token path is untouched.

## Paired Actions, 2026-12-27

Run `52119143684`, job `161159715872`, passed at `20183a044238ffefe98735756fc5f2fd91238f9e`. Artifact `17980232391` (`history-forwarded-direct`), SHA-256 `2ee80e9e143dc2da8c06003a0e0ed40cb783bbc6d662458b4e8115593d528da2`. Each scenario directory has `go.jsonl` and `rust.jsonl` direct traces, logs with takeover boundaries and JSON process reports. The 40 direct rows in each leg matched by method, peer, status and message. The following counts explicitly exclude Go-owned portions of the candidate leg from Rust credit.

| Method | All-Go leg OK / error | Rust-owned OK / error | Assertions |
| --- | --- | --- | --- |
| ResetWorkflowExecution | 8 / 10 | 6 / 6 | Ordered A,B,A creates three distinct forks; each immediate retry returns its current run. Finish IDs 1 and 999 give InvalidArgument. SQL checks ancestry, node 4, termination, counts and current pointer. Go retries before and after completing the final fork. |
| PauseWorkflowExecution | 4 / 6 | 2 / 3 | Rust accepts the first explicit-run pause and later an omitted-run replay of the Go pause. InvalidArgument for long reason, FailedPrecondition for conflicting or empty IDs. Original event and metadata retained. |
| UnpauseWorkflowExecution | 2 / 4 | 1 / 2 | Rust handles the second round after Go → Rust takeover. Long reason rejected, unpause clears metadata and schedules one task, repeat fails with FailedPrecondition. |
| RespondWorkflowTaskFailed | 2 / 4 | 2 / 3 | Both real tokens succeed; malformed input is InvalidArgument; replay and wrong attempt are NotFound. Database next ID remains 5; public event counts 5,6,5,5. Go reopens attempt 3 and rejects the previous token. |

M2 handoff: integrate the single combined workflow, shared runner, three fixtures, scenario selection and one Rust error translation together. Do not also apply the older fixture branches. Re-run via workflow dispatch after integration or add the target branch to the workflow filter. No concurrent reset races, in-flight pause, speculative tasks or versioned workers are claimed. No activity or time-skipping workload was run.
