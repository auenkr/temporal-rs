# Native scheduler local StartWorkflow attempts

On `t3/m1-schedule-local` after the [remote SDK fixture](worker-schedule-live.md)
`16621d3d3`, pick `b420113ea`, `073302694`, then `2c6018147` in order.
The first two set up the test and correct the expected Go marker. The third
contains the runtime fix in temporal-workflow/src/task.rs and the final CI
checks. The fixture reuses the remote test's direct Go client adapter only.
No startup, shared registration or History edits.

[Actions 52224330393](https://github.com/auenkr/temporal-rs/actions/runs/52224330393)
passed on `2c60181474b8564c7ba05e8b0b6d1689327a5896`, job `161497341049`,
artifact `18022151999` (schedule-local). All 41 temporal-workflow library
tests and formatting passed. Go pin `6f1263af4e13f70502187053004d4680d582e043`.

A disposable Go cluster with PostgreSQL ran the pinned SchedulerWorkflow
and the Rust native scheduler on separate queues. Each paused schedule
received one immediate manual ALLOW_ALL trigger. The scheduler supplied
its own 60-second schedule-to-close budget, five-second start-to-close
timeout and retry policy with a one-second initial interval. The isolated
Rust example allows a loopback-only activity frontend override. Workflow
polling stays on the cluster.

| Injected start response | Calls on each side | Marker attempt | Backoff (ns) | Actions |
| --- | ---: | ---: | ---: | ---: |
| Typed WorkflowExecutionAlreadyStarted | 1 | 1 | -1 | 0 |
| Two generic AlreadyExists then success | 3 | 3 | 0 | 1 |

The test verified one local marker linked to the expected worker's completed
workflow task, no remote activity schedule, no failed or timed-out workflow
task, stable nonempty request ID on retry and the observed schedule action
count. Duplicate markers carried the exact permanent application type and
message. Success markers and recent actions identified the synthetic run.

Run `52222672613` exposed a fixture assumption that failure backoff was zero.
Run `52223529548` verified both Go controls and showed Rust writing zero for
the same permanent failure where Go wrote -1 ns. The Rust fix records -1
when a retry policy exists, the application failure is explicitly permanent
and no retry delay was selected. Positive backoffs and retry scheduling are
unchanged. Replay schedules timers only for positive values. This is shared
local activity marker code, so the change also applies to other workflows
meeting those conditions.

This is separate from the remote activity's three-attempt exhaustion test.
Here success was injected on call three. No retry ceiling or exact timing is
inferred. No real target was started. The test does not cover production
namespace polling, catch-up-based deadlines or other terminal error classes.
