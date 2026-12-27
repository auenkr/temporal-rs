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

## Initial standalone cancellation on Rust History

Register the generated NexusOperationService on the History listener, not
the workflow HistoryService. Only RequestCancelNexusOperation is implemented.
Use the operation archetype for both current-run lookup and exact-run access.
The CHASM transition checks request ID before terminal state. A matching ID
returns without committing a touched tree, scheduling a second delivery or
requiring the endpoint to still exist. For a new request, check the stored
endpoint ID and same-namespace worker target before persisting; dispatch
checks the target again. An unsupported target aborts the transaction.

The reverse control creates a second asynchronous operation in Go. After
takeover the selected History handles the public cancellation through Go
Frontend, including current and exact run retries, a conflicting ID and a
retryable attempt 1. Go must observe BACKING_OFF on handback before the
persisted retry deadline, then deliver attempts 2 and 3. Acknowledgment
leaves the operation RUNNING until a separate cancellation completion.
Both owners check duplicate and conflicting requests before and after close.
Use serviceerror.ToStatus for public SDK errors, status.Code for direct gRPC.
The Go Frontend can briefly retain a refused connection after swapping the
History process; retry that transport failure with the same request ID only.

Full CI 51914659924 passed at `6208abfce22f5f3d8eec4ba4fa7de4346de821cb`,
including Rust checks, Go harness, production swaps and isolated Worker runs.
Focused `nexus_standalone` 51915686467 passed the pinned Go baseline and
eight candidate runs at `da5e4862e7c6e231066afc0290785005b4a1661e`.
The only change between these revisions is the eval's bounded retry for
refused connections observed in 51912825989. Production Rust is identical.
Go still creates the asynchronous operation and serves public Frontend RPCs;
this is not coverage of Rust start, describe, poll or unsupported destinations.

## Standalone worker creation and ownership transfer

History StartNexusOperation now locks the current operation ID in the Nexus
archetype and persists a new CHASM tree with its visibility, deadline and
outbound tasks. The public request ID belongs in the execution state, not
the operation's generated invocation request ID. The latter and a serialized
root reference go into the callback header. A duplicate start or USE_EXISTING
returns the original run with Started=false; FAIL returns the typed existing
run and original start request ID. Both creation and outbound delivery check
the endpoint ID and same-namespace worker target. Neither external nor
cross-namespace delivery is enabled.

Focused Actions 51923812261 passed the Go baseline and Rust History but
caught a Go History restart with Rust Matching while the last operation was
still SCHEDULED. Capturing the callback in the worker does not prove that
History committed its asynchronous start result. Poll for STARTED and check
the token before stopping the worker or History. The Rust poll pins the run
after resolving it, releases the lease between reads, and uses the configured
long-poll timeout and caller deadline buffer. It rechecks at 100 ms intervals
rather than subscribing to change notifications.

The selected owner creates successful, reverse-canceled and timed-out runs.
Go replays the starts, checks typed conflicts and USE_EXISTING, and describes
RUNNING/STARTED with one attempt and the correct worker token. Go still
creates the failed and forward-canceled controls and handles public Frontend
RPCs and Describe. This does not test legacy worker errors, synchronous
results, start retry/backoff, closed-ID reuse, or long-poll expiration.
Creation with callbacks, links or failed-only reuse remains unsupported.

## Direct History Nexus, 2026-12-27

Branch `t3/codex-history-nexus-direct` combines `984748389` and `40e2ba060`.
Actions `52034587261` (`e222e49d8`) passed standalone checks on both owners
but exposed the Rust system service's generic Unimplemented responses.
Actions `52036629078` (`4e56a3321c591d730facfa79bda401fbc8ae45b9`)
passed `evals.yml` with `scenario=nexus_standalone history_trace=true
frontend=go history=rust matching=go worker=go iterations=1`, PostgreSQL,
against all Go (pinned `6f1263af4e13f70502187053004d4680d582e043`).
The trace flag selects the direct fixture, not the existing ownership swap.
The harness verifies History PID/executable/listener before and after, and
the actual 127.0.0.1:7234 peer per RPC. Compare `history-peers/{go,rust}/nexus.jsonl`
in order, replacing only the run ID already verified in the conflict message.
No request bodies, credentials or task tokens are in these traces.

Two services share the listener. CHASM NexusOperationService starts a worker
operation, replays it, rejects another request (AlreadyExists), polls STARTED,
accepts cancellation and its replay, and rejects a conflicting cancellation
(FailedPrecondition). A Go poller answers the actual cancel. Decoded PostgreSQL
rows prove the root remains STARTED with its endpoint and token and the child
is SUCCEEDED with the original reason, request ID and timestamps, one attempt each.

HistoryService dispatches the system endpoint. With
`history.enableSignalWithStartFromWorkflow` enabled, binary protobuf starts a
new workflow, JSON protobuf signals that same run. Assert the marked binary
response, request-ID link and Nexus URL, one SQL root and next event ID 4
after creation, then two signals in history. Missing service and operation
return Unknown/NOT_FOUND on both RPCs. The only production operation is
synchronous: CancelNexusOperation returns Unknown/NOT_IMPLEMENTED, not OK.
Successful standalone RequestCancelNexusOperation is **not** evidence of a
successful system cancel. No test-only async service was installed. This
does not establish parity for malformed inputs, time skipping, cross-namespace
dispatch, or disabled-operation errors.
