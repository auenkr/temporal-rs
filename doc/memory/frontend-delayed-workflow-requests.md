# Signals and cancellation during first workflow task backoff

The live fixture uses a five-minute WorkflowStartDelay and an isolated
workflow and task queue per case. Run the focused terminal_business_ids
matrix with EVALS_DELAYED_REQUESTS=true. Each History implementation
stays up as the public Frontend changes from Go to Rust. Each Frontend
writes and reads its own cases against the same History. Go Matching
delivers the task. All interactions use public WorkflowService calls.

## Pinned semantics

In service/history/api/signalworkflow/api.go a plain signal suppresses
task creation while IsWorkflowPendingOnWorkflowTaskBackoff is true.
RequestCancelWorkflowExecution takes the new-workflow-task path in
service/history/api/requestcancelworkflow/api.go. SignalWithStart on an
existing run separately checks history.enableSignalWithStartWorkflowTaskBackoff
in service/history/api/signalwithstartworkflow/signal_with_start_workflow.go.
The default is false. Changing that setting changes the expected order.

The eval checks the open run and its future execution time. It sends
the same signal twice, checks the response links and recorded request ID,
rejects a mismatched first execution run ID with NotFound, then sends
the same valid cancellation twice. A worker receives one task and
explicitly completes it with CancelWorkflowExecution. Requesting
cancellation alone does not close the run. The worker's history must
match the public read including signal and cancellation attributes.

The two expected event sequences differ at positions three and four.

| Event ID | Plain signal | SignalWithStart on an existing run |
| --- | --- | --- |
| 1 | WorkflowExecutionStarted | WorkflowExecutionStarted |
| 2 | WorkflowExecutionSignaled | WorkflowExecutionSignaled |
| 3 | WorkflowExecutionCancelRequested | WorkflowTaskScheduled |
| 4 | WorkflowTaskScheduled | WorkflowExecutionCancelRequested |
| 5 | WorkflowTaskStarted | WorkflowTaskStarted |
| 6 | WorkflowTaskCompleted | WorkflowTaskCompleted |
| 7 | WorkflowExecutionCanceled | WorkflowExecutionCanceled |

After closure another cancellation succeeds and a fresh signal returns
NotFound. Neither may append an event. Describe, List with ExecutionDuration
below zero, and ListClosed must return the same run, Canceled status and
exact signed difference between close time and scheduled execution time.

## Evidence

[Focused run 52985656749](https://github.com/auenkr/temporal-rs/actions/runs/52985656749)
checked out 2e9b44476 via a84b3031f. Both signal paths passed with
each of the four Go/Rust Frontend and History combinations. All eight
histories contained exactly seven events in the expected order. Each
run's three duration values agreed to the nanosecond and were negative
by about four minutes and 58 seconds. Formatting and Go vet passed.
The initial run 52985213252 stopped on a duplicate eval import and did
not execute the cases.

No production change was indicated. This checks default SignalWithStart
behavior on an existing run. It does not cover starting a new run via
SignalWithStart, enabling the backoff setting, or waiting for the
original five-minute timer to fire.
