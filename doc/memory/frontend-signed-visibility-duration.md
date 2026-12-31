# Signed durations in standalone visibility lists

Pinned Go computes execution_duration in chasm/lib/activity/frontend.go
and chasm/lib/nexusoperation/frontend.go with durationpb.New applied to
CloseTime.Sub(StartTime). Missing or Go-zero timestamps suppress the
duration. Equal timestamps produce a present zero. Reversed timestamps
produce a signed duration, and time.Time.Sub saturates at the signed
64-bit nanosecond bounds.

At 6128db44a the Rust Frontend's shared times helper converted the
difference to std::time::Duration. Negative differences failed conversion
and became absent. Positive differences beyond Go's duration range could
also exceed Go's result. The fix uses the existing signed Go duration
encoder after saturating the difference. It changes only list response
construction for standalone activities and Nexus operations.

## Reproduction

Use the focused live_business_ids Actions job with CHASM_TERMINAL=true
and EVALS_SIGNED_DURATION=true on the disposable PostgreSQL fixture.
Leave CHASM_RUST_HISTORY false to isolate the two production Frontends
against one Go History. First verify the normal terminal list, count and
division controls. For each Frontend, the fixture changes close_time for
only the two known terminal visibility rows, guarded by namespace, run,
start and previous close timestamps. It requires exactly one update per
row and restores each original timestamp with the reverse condition.

The eval expects the original complete list messages with only close_time
and execution_duration changed. A skew of -1.250001 seconds exercises
negative seconds and nanos at PostgreSQL microsecond precision. This
models stored timestamps and does not reproduce a physical clock jump
or change History state. The Rust unit test adds absent, Go-zero, equal,
positive, negative and both overflow cases.

[Focused run 52981816935](https://github.com/auenkr/temporal-rs/actions/runs/52981816935)
used verification commit 800e1161f to check out 4759c09c0. Go and Rust
each returned -1.250001s for both activity and Nexus list entries. Both
restores, ordinary terminal comparisons, the signed_visibility_duration
unit test, Rust and Go formatting checks and Go vet passed.

## Workflow Describe and List after early termination

A negative workflow duration is reachable without clock manipulation.
Start a workflow with a five-minute WorkflowStartDelay and terminate
it immediately. ExecutionTime includes first-task backoff. CloseTime
can precede ExecutionTime even when it follows StartTime.

Pinned Go service/history/workflow/mutable_state_impl.go uses
GetWorkflowExecutionDuration for both DescribeWorkflowExecution and
the close visibility write. It returns zero for Go-zero close time or
absent execution time, otherwise the signed CloseTime.Sub(ExecutionTime).
At f1780d056 Rust History clamped Describe to zero. The visibility writer
already preserved the signed value. Both Frontends pass through the
History duration. ListWorkflowExecutions and ListClosedWorkflowExecutions
read stored signed nanoseconds. Recomputing from SQL timestamps would
lose precision on PostgreSQL.

The workflow eval checks that the open Describe has no duration, verifies
the requested backoff and terminates that run. Closed Describe must
match the exact signed timestamp difference. Modern List with a negative
duration filter and legacy ListClosed with a workflow ID filter must
return the same run, terminal status and exact protobuf duration. The
second Frontend reads the same run after replacement.

The existing signed visibility fixture also checks Activity and Nexus
Describe while each SQL close timestamp is skewed. History still owns
the actual close and schedule timestamps. Its response must preserve
their original nonnegative difference. Rust Activity Describe already
uses signed subtraction. Nexus Describe now uses the common clock::sub
helper to saturate negative overflow at i64::MIN instead of i64::MAX.
Both standalone list paths share that helper. The overflow boundary is
covered by the shared list unit test, not by a centuries-long live run.

[Focused run 52983388377](https://github.com/auenkr/temporal-rs/actions/runs/52983388377)
checked out ce1c4b800 via 66bac75e4. Use terminal_business_ids=true,
EVALS_SIGNED_DURATION=true and EVALS_WORKFLOW_DURATION=true to reproduce.
Both Frontends and all three workflow methods agreed within each run.
Go History returned -4m59.60012752s and Rust History returned
-4m59.600169129s on separate executions with independent termination
times. The standalone Describe controls, signed lists, restores, unit
test, Rust and Go formatting and Go vet passed.
