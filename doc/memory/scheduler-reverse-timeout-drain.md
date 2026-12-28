# Reverse BUFFER_ALL: natural blocker timeout

Isolated from cancellation on `a548d76a5`. Existing `scheduler_completion`
injects a timeout failure into `CompleteNexusOperationChasm`; it tests the
receiver, not a real run timer, callback scheduling or ordered V1 drain.

`scheduler_timeout_blocker: true` selects one timed-out schedule per lane
within `scheduler_to_workflow_drain`. The default controls remain unchanged.
Go seeds a one-minute run under a one-hour execution limit with no retry
policy. After export and takeover require a standby callback before the
deadline and zero deferred targets. No worker polls or closes the blocker.
Require a TimedOut history close at or after the run deadline (1ms precision),
RetryPolicyNotSet, no successor, and one successful callback delivery.

Pinned `go/service/history/workflow/mutable_state_impl.go:1029` maps that
close to `operation exceeded internal timeout` and empty TimeoutFailureInfo,
not the StartToClose failure used internally to calculate retry backoff.
Check the exact retained failure before and after handback, full invoker
including status and event close time, two deferred targets in enqueue
order with one open across handback, stable source and legacy ownership.

Baseline `52140907133` at `d2031ffe2`: pinned Go passed in 71085.9 ms.
Mixed History failed after 1m18.437063224s waiting for callback delivery;
the callback was still in standby, not in a failed delivery attempt.

Rust `engine/timers.rs::time_out_run` closes via
`time_out_workflow`, not workflow-task completion. The latter calls
`prepare_callback_workflow_task`; the timer path does not. The internal
callback invocation also lacks a timed-out event mapping on this base.
Candidate `1f28d85f7` prepares the validated callback in the terminal
timeout transaction only when there is no successor. The close guard admits
TimedOut only for internal scheduler callbacks. The invocation maps the
terminal close event to the exact Go failure above. No test assertion,
timer window or retry/cron successor handling changed.

Actions `52144091418` at `cc9950c35` passed `scheduler_to_workflow_drain`
once per lane: pinned Go 71528.8 ms, mixed History 73445.7 ms. Both saw
the standby registration before expiry, successful first-attempt delivery,
the exact retained timeout and ordered two-target drain across handback.

M2: after failed-blocker support `8b82591fc`, take Rust-only
`1f28d85f744ee323e3354801741b76c73637f48f`. For the optional comparison
port `01b954751` under `evals/` and the reusable workflow input and env in
`.github/workflows/evals.yml`. Preserve the cancellation controls when
merging the scenario switches. Omit the branch-specific caller and trigger
commits `d2031ffe2` and `cc9950c35`.

When combining with cancellation `493b82494`, retain both event mappings
and allow Failed, Canceled and TimedOut for the internal destination only.
The paired timeout probe does not exercise a whole-chain execution timeout,
external callback delivery or a retry successor.

## Combined M2 verification

[Actions 52269859355](https://github.com/auenkr/temporal-rs/actions/runs/52269859355/job/161643874394)
passed at `af0557a1a`. Standard Evals accepts `scheduler_timeout_blocker=true`
for manual and reusable calls with `scenario=scheduler_to_workflow_drain`
and one iteration. No branch caller was added. Go and Go → Rust → Go
each observed the standby callback before the deadline, TimedOut closure
without a successor, one successful first delivery and two completed targets
in enqueue order. Mixed History drained nominal 10:06:00Z then 10:05:59Z.
The internal guard retains Failed and Canceled alongside TimedOut.
The default non-timeout controls remain separate and were not rerun here.
