# Workflow lock deadlines and custom background budget

Increment beyond `e3552dbab` only. Use `lock_deadlines: true` with `race_termination: true` and `scheduler_to_workflow_drain`. The disposable runner copies the matrix config and sets `history.cacheNonUserContextLockTimeout` to 1100 ms. Short probes run after confirmation of the same two-second held close transaction, not in a separate suite.

Actions `52170154937` at `2198a9b95`: the 300 ms background deadline and custom timeout already matched. For a 1250 ms API waiter pinned Go returned BusyWorkflow at 751.49 ms; Rust returned DeadlineExceeded at 1251.03 ms. Go `service/history/workflow/cache/cache.go` reserves 500 ms only if the resulting deadline is still in the future. Rust now carries the absolute API deadline and recomputes that remainder at each cache semaphore acquisition. A nonpositive remainder leaves the caller deadline in control. Background waits retain the startup-configured duration.

Actions `52173034009`, job `161332387516`, at `fffc43de0` passed. Elapsed milliseconds, Go / Rust:

- 300 ms background: 300.68 / 300.52, DeadlineExceeded.
- 300 ms API: 300.90 / 300.23, DeadlineExceeded.
- 1250 ms API: 751.12 / 751.18, ResourceExhausted.
- 15 s background: 1101.68 / 1101.79, ResourceExhausted.
- 15 s API: 2008.63 / 2018.59, NotFound after close.

Both busy responses require `Workflow is busy.` and one BusyWorkflow/Namespace detail. All four blockers retained the winning payload, one delivered callback and two ordered targets through handback. These are client-observed deadlines, not a measurement of server cancellation latency. One iteration per lane; no exact 500 ms boundary or no-deadline assertion.

M2: take `2198a9b95` excluding the isolated branch trigger, then `fffc43de0`. No earlier lock patches to reapply.
