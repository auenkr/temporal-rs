# Frontend schedule and deployment rollout

## Live rollout extension

Actions `51996050210` passed at `b5866ca1a3ab5a7b12ad7981f0c763538cd5fc0c` on `t3/codex-frontend-rollout-live`. Same selector, config and service isolation as below; 14 required successful RPCs now include SignalWorkflowExecution. Both implementations produced identical observations:

- Resuming a paused three-second interval schedule with one action left caused an automatic blue completion without a trigger RPC. The budget reached zero. After promotion, a manual trigger still completed on green; the schedule recorded exactly two actions.
- With green at 37.5%, each `report-fraction-0` through `report-fraction-7` was checked against pinned Go's `common/worker_versioning/worker_versioning.go` threshold `100 * farm.Fingerprint32(id) / 2^32 <= percentage` using floating-point division. Only ID 4 routed green. This checks deterministic assignment, not a statistical split. The separate 100% probe also completed on green.
- Two running workflows reported blue and their respective versioning behaviors before ramping. After promotion, signals released those same runs. First and last completed task identities were blue/blue for pinned and blue/green for auto-upgrade, with matching SDK results.

No Frontend discrepancy observed. One iteration per implementation; this does not establish long-term scheduler reliability or ramp distribution across a population.

## Original explicit-trigger comparison

GitHub Actions run `51995075389` passed at `218bf6ceb031885f07639a0f5cab81806ca812f0` on `t3/codex-frontend-rollout`. The `Frontend rollout parity` workflow runs `EVALS_SCENARIO=frontend_rollout` with `evals/config/frontend-reporting.yaml` on separate PostgreSQL databases. Only `FRONTEND_IMPL` changes from `go` to `rust`; History, Matching and Worker remain Go. The harness traces gRPC calls to `127.0.0.1:7233` and checks listener ownership before and after each run.

Both runs observed the same sequence with two concurrent pinned Go SDK workers on one queue:

1. Set blue current, resume the schedule and trigger it. The scheduled execution returned `report-sdk-blue`.
2. Pause, ramp green to 100% while blue remains current, and start a direct execution. It returned `report-sdk-green`.
3. Promote green, verify the ramp cleared, resume and trigger again. The second scheduled execution returned `report-sdk-green`. Pause again, check exactly two schedule actions and delete the schedule.

Each completion required a matching SDK result, deployment/build in DescribeWorkflowExecution, completed status, five history events and the matching WorkflowTaskCompleted identity. Routing writes had to advance conflict tokens and agree with readback. The workflow compares stable REPORT lines and required successful RPCs, preserving raw traces rather than comparing timing-dependent polling retries. Go formatting and Rust Frontend formatting passed. No production discrepancy was demonstrated.

Scope: one iteration per implementation, explicit triggers with automatic firing deferred, new executions only. This does not test timer-driven firing, fractional traffic distribution or migration of in-flight workflows.
