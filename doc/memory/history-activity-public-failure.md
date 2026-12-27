# Oversized public activity payloads during cancellation

Fixture `7e28de5eea8e20e4b97583f0c29123085006a70f` extends the undispatched
public comparison on `9ba7bfdb`. No Rust changes. These are source expectations,
not Actions results. Use the existing reusable public workflow only after the
direct comparison is reviewed. Run with the matrix's default 2 MiB blob limit.

`go/service/frontend/workflow_handler.go` takes three different public paths:

- Oversized completion result becomes a non-retryable server failure with
  `FailureReasonCompleteResultExceedsLimit` instead of a completion.
- Oversized cancellation details become `FailureReasonCancelDetailsExceedsLimit`
  via History failure, not a cancellation acknowledgement.
- Oversized `RespondActivityTaskFailedById` failure becomes a server failure
  with `FailureReasonFailureExceedsLimit`. Frontend includes the replacement
  in response `Failures` only if History accepts the write. For this input
  `go/common/failure/failure.go` retains the short application type and message
  as the cause but drops the large details. The fixture constructs this expected
  cause independently rather than invoking the truncation helper. Oversized
  last-heartbeat details are a different branch and are not exercised here.

`respondactivitytaskfailed/api.go` resolves current run when omitted, resolves
activity ID and checks start validity before recording progress or retry state.
All three oversized paths must reject an unpolled activity as task NotFound.
The public fixture compares the persisted row before and after the rejected
requests and then requires a clean small forced completion.

For a pending cancellation, poll first. Otherwise the workflow-task command
handler immediately cancels the unstarted activity. The running case requires
attempt one, transient start, cancel flag and request event 10. The pinned
`RetryActivity` tests absence of retry policy first, then cancellation **before**
non-retryable failure. With this fixture's retry policy, the public call succeeds
but history must contain a failure with `RETRY_STATE_CANCEL_REQUESTED`, not
`NON_RETRYABLE_FAILURE`, completion or cancellation. Require the linked transient
start, exact replacement, one follow-up workflow task and no persisted activity.

Use separate workflows for the three payloads and explicit/omitted run IDs.
Both run selectors must reject late completion, cancellation and failure with
the missing-ID status. Repeat after Go takeover. The fixture attempts all
initial cases before takeover; if any fails, takeover checks are not reached.
No assertions cover concurrent run replacement, transport retries or crashes.
