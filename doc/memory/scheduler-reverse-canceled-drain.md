# Reverse BUFFER_ALL: worker-canceled blocker

Base `a548d76a5` includes the failed-blocker support. Eval `8ac6355b` adds
a third independent schedule after the success and failure controls. The
worker issues CancelWorkflowExecution with two payloads including its run ID.
This tests a worker close command, not an external request-cancel RPC.

Pinned Go `service/history/workflow/mutable_state_impl.go:1005` constructs
`operation canceled` with CanceledFailureInfo containing the close details.
`chasm/lib/scheduler/completion.go:42` restores Canceled rather than Failed.
The Rust candidate changes only the internal scheduler close guard and
workflow completion mapping. No external callback or update expansion.

Require matching history details, exact retained failure before and after
drain, full invoker status and close time, callback success on attempt one,
and SQL target counts 0 → 1 → 1 across handback → 2 in enqueue order.
Keep the closed source and V1 owner stable. Go control restarts Go; mixed
changes only History Go → Rust → Go.

Baseline `52138847462`, job `161222756341`, at `f417755c2`: pinned Go
passed in 68733.6 ms. Mixed History failed at the cancellation command:
`reverse blocker Canceled: cancel blocker: unsupported callback tree or task`.
This was a rejection at workflow close, not a callback delivery failure.

Candidate `52139006948`, job `161223278124`, passed at `77f307a38`.
`scheduler_to_workflow_drain` passed once per lane: pinned Go 69236.4 ms,
mixed History 74289.4 ms. Each iteration includes completed, failed and
canceled schedules with the checks above. Both runs used the same eval
`8ac6355bc`; Rust `493b82494` is the only production change between them.

M2: after failed-blocker eval `f2a7907ec` and Rust `8b82591fc`, take
`8ac6355bc` (eval) then `493b82494` (Rust). Omit branch triggers `f417755c2`
and `77f307a38`. The separate natural timeout run `52140907133` is pending
and excluded, as are external cancellation requests and callback retries.

## M2 integration and baseline resolution

[Pre-fix job 161222756341](https://github.com/auenkr/temporal-rs/actions/runs/52138847462/job/161222756341)
finished with `reverse blocker Canceled: cancel blocker: unsupported callback tree or task`.
[Combined job 161599977152](https://github.com/auenkr/temporal-rs/actions/runs/52256553538/job/161599977152)
passed at `71d758119` after eval `e99416100` and internal callback fix
`4f335cdb4`. Standard Evals ran one iteration per lane. Go and Go → Rust → Go
each logged Completed, Failed and Canceled with a successful first callback
and two completed targets in enqueue order for each schedule. The existing
active-export crash path remains separate. Neither isolated trigger was
included. This comparison excludes natural timeout and external cancellation.
