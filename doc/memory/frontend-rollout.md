# Frontend schedule and deployment rollout

GitHub Actions run `51995075389` passed at `218bf6ceb031885f07639a0f5cab81806ca812f0` on `t3/codex-frontend-rollout`. The `Frontend rollout parity` workflow runs `EVALS_SCENARIO=frontend_rollout` with `evals/config/frontend-reporting.yaml` on separate PostgreSQL databases. Only `FRONTEND_IMPL` changes from `go` to `rust`; History, Matching and Worker remain Go. The harness traces gRPC calls to `127.0.0.1:7233` and checks listener ownership before and after each run.

Both runs observed the same sequence with two concurrent pinned Go SDK workers on one queue:

1. Set blue current, resume the schedule and trigger it. The scheduled execution returned `report-sdk-blue`.
2. Pause, ramp green to 100% while blue remains current, and start a direct execution. It returned `report-sdk-green`.
3. Promote green, verify the ramp cleared, resume and trigger again. The second scheduled execution returned `report-sdk-green`. Pause again, check exactly two schedule actions and delete the schedule.

Each completion required a matching SDK result, deployment/build in DescribeWorkflowExecution, completed status, five history events and the matching WorkflowTaskCompleted identity. Routing writes had to advance conflict tokens and agree with readback. The workflow compares stable REPORT lines and required successful RPCs, preserving raw traces rather than comparing timing-dependent polling retries. Go formatting and Rust Frontend formatting passed. No production discrepancy was demonstrated.

Scope: one iteration per implementation, explicit triggers with automatic firing deferred, new executions only. This does not test timer-driven firing, fractional traffic distribution or migration of in-flight workflows.
