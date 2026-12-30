# History cancellation and scheduler timer restart

`wip/dec30-child-timers-d3a7a0d97` at `f49a21d3f4a679168ffa18fe773c7ae75fc21b12`
combines History `9ce172824..e5f78d48d` and schedule `08cc56d3e..c00de23f5`
above `d3a7a0d97`. The two timeout initializer lint fixes remain. The
scheduler selector conflicts were resolved by retaining scheduler_pending_patch
and adding scheduler_timer_restart alongside it in the workflow, overlay,
instrumented build, Go harness and History-only comparison. Existing guards
and the marker fix remain unchanged. The [cancellation](history-state-requested-cancellation.md)
and [timer restart](schedule-selected-handover.md) focused probes are
separate from the standard matrix.

[Go and Rust formatting](https://github.com/auenkr/temporal-rs/actions/runs/52858586117)
passed before CI. The runner reported the unchanged Git tree
`adece5f1807765bda14ccdb217b5b03db239b819`. The CI API then showed zero
prior runs for the SHA. The single [full dispatch](https://github.com/auenkr/temporal-rs/actions/runs/52858726659)
passed on attempt one in 20m55s. Twelve jobs passed and only affected
skipped. [Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52858726659/job/163634511975)
passed the cancellation and parent-close tests, strict Clippy and both
9,893-message protobuf comparisons. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52858726659/job/163645028989)
reported 22 passing scenarios per report across 23 reports and 16 service
configurations. The matrix referenced the candidate SHA. All ten artifacts
matched that revision and were unexpired. Evidence is separate for main reuse.
