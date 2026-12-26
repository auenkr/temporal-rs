# Standalone Nexus deadlines on History handoff

Base `6fab8aeb`, Go submodule `6f1263af4e13f70502187053004d4680d582e043`.
Run `evals.yml` with `scenario=nexus_standalone`, `iterations=1`, Rust
History and Go Frontend, Matching and Worker. The baseline uses Go throughout.

The Rust CHASM library already registered the three deadline handlers. History
rejected running standalone roots before reaching them. Dispatch persisted
logical deadlines through the live tree so the handler validates the current
operation status. Use UpdateCurrent for the running owner, not the historical
callback write mode. On closure, record execution close time and retention
deletion just as for a standalone completion.

Go starts an async operation with a 40s start-to-close deadline and 5m
schedule-to-close limit. The replacement must own History before the earliest
deadline. Check visibility and reject late completion before handing back;
otherwise Go might fire the timer itself. Go reads the timeout cause through
both the exact run and current pointer. Only start-to-close is exercised live;
this does not establish standalone invocation retries or cancellation delivery.

Run 51901764386 passed the Go baseline but the mixed setup raced Go endpoint
registration. Retry only the new queue's missing-name error for up to 10s,
keeping the original request ID. Do not retry completion assertions.

Actions run 51903101436 passed the all-Go baseline and Rust History handoff
at `8d84873dbd56bf2b0c38736b6ed3907c30b3909e` with the settings above.

## Standalone worker cancellation and durable retry

Actions run 51908680698 at `d2fdc5f5eee9f86a9e0ee793ddb8917be0ef1eca`
passed all eight `nexus_standalone` configurations, four with Rust History
owning the retry. Go starts the operation, receives the same cancel request
twice, and persists a retryable worker failure on attempt 1. Describe must
show BACKING_OFF, a failure and a future retry time before History changes.
Use `nexusoperation.retryPolicy` (16s initial and maximum in the fixture),
not the legacy HSM policy. The replacement must arrive before the deadline.

The worker checks service, operation, original custom header and token on
each delivery. Attempt 2 fails again; the selected owner schedules its own
backoff and delivers attempt 3. Acceptance is not terminal for the operation:
the separate canceled completion must succeed and its replay must fail with
FailedPrecondition. After handback, Go checks exact and current reads for
SUCCEEDED cancellation, attempt 3, reason, timestamps, cleared failure and
retry time, and the separate canceled outcome. The same run also retained
the timeout, late completion, success and failure controls.

This covers same-namespace worker endpoints through Matching. Rust validates
the physical task before and after I/O. External and cross-namespace delivery
are explicitly unsupported. Go still handles the public cancel request and
initial dispatch. The run does not cover standalone start retries, principal
propagation, endpoint replacement or non-retryable cancellation failures.
