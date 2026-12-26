# Workflow pause and time-skipping RPCs

`frontend_pause_time` runs in the paired Frontend trace workflow. `evals run` uses public gRPC 127.0.0.1:7233 on separate PostgreSQL databases. The trace overlay instruments the eval client. History, Matching and Worker use pinned Go on both sides. Only Frontend changes. The fixture enables `frontend.WorkflowPauseEnabled` and `system.workflowTimeSkippingEnabled` for `frontend-pause-enabled` only. The standard randomly named namespace keeps both defaults.

| WorkflowService method | Default namespace | Enabled namespace |
| --- | --- | --- |
| PauseWorkflowExecution | Unimplemented from the namespace feature check | OK for first and identical request, FailedPrecondition for conflicting request |
| UnpauseWorkflowExecution | Reaches History and returns FailedPrecondition on a running execution | OK after pause, InvalidArgument for oversized reason |
| PollWorkflowExecutionTimeSkipping | PermissionDenied for a valid workflow and fast-forward ID | InvalidArgument for specific run or blank ID, OK for completed and mismatched IDs |

The disabled pause response alone cannot show implementation coverage. Require an OK wire trace for each method and compare the full sorted method/status multiset. Check a single pause and unpause in persisted history after replay, plus delivery of the signal sent during pause. The time-skipping workflow waits for a signal so its idle task can advance to the 30-minute target. Poll twice for the same completed ID. A different ID yields a successful RPC carrying a failed polling result and the current fast-forward ID. Check both the response and the workflow's final result. This focused comparison does not exercise schedules or cross-run fast-forward propagation.

Actions 52002275918, trace job 160785079720, passed at 42b2ae8757ccc75389e37e417da843bbe2aba08d from c65bc7f43. The filtered traces matched all 14 calls per side. Each had six OK, three FailedPrecondition, three InvalidArgument, one PermissionDenied and one Unimplemented. All three RPCs had enabled successes. No production change was needed. The workflow runs the focused scenario on the isolated branch and includes it in the suite. The focused run does not require full inventory coverage.
