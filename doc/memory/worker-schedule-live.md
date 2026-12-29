# Live StartWorkflow activity retry decisions

[Actions 52220751574](https://github.com/auenkr/temporal-rs/actions/runs/52220751574)
passed on attempt 1 at `16621d3d311259e2c54d1de38dcd4157393caabe`.
Job `161485875652`, artifact `18019977731` (schedule-live, live.log).
Apply the evaluation after [the SDK error fix](worker-schedule-sdk-errors.md)
`f71130700` on Worker base `b11f702fd`. The evaluation adds no runtime or
registration changes.

A disposable PostgreSQL cluster ran Go services at
`6f1263af4e13f70502187053004d4680d582e043`. A Go driver workflow scheduled
the production StartWorkflow activity on separate Go and Rust SDK queues.
The Rust drainage example uses the existing VersionActivities registration.
Both clients sent the start to a loopback gRPC fixture using the same
AlreadyExists code and message (exists), with different service error types.
The endpoint checked the namespace override and request ID on every call.
The activity retry policy allowed three attempts with a one-second interval.

| Service error | Go calls / final attempt | Rust calls / final attempt | Persisted retry state |
| --- | --- | --- | --- |
| WorkflowExecutionAlreadyStarted | 1 / 1 | 1 / 1 | NonRetryableFailure |
| AlreadyExists | 3 / 3 | 3 / 3 | MaximumAttemptsReached |

All four driver workflows observed the exact application type. Closed history
linked the scheduled activity to the expected queue, worker identity, final
attempt and failure, including message, non-retryable bit and retry state.
Independent call counts agreed with the final attempt. The artifact records
each run ID. Formatting passed.

This exercises live remote SDK activity polling, failure serialization and
server retries. Only the target start response was injected. The driver
does not exercise the scheduler workflow's local activity path, production
namespace queue startup, a real target conflict or exact retry timing.
