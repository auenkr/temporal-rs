# History signal backfill and scheduler timer integration

`wip/dec31-signals-timers-e79e815de` at `e030333b6b448b75b5a83eaec3f29804868c9948`
combines History `e5f78d48d..cff28c295` and schedule `c00de23f5..469df8102`
above `e79e815de`. The workflow, Go harness and production comparison retain
`scheduler_pending_patch` and `scheduler_timer_restart` alongside the queued,
full and overlap timer selectors. The generator retains the time bounds and
uses the incoming conditions for a running leader and a full timer slot.
Cache actions, retry selection and the strict Worker gate are unchanged.

[Formatting](https://github.com/auenkr/temporal-rs/actions/runs/52873362714)
checked `722df584d` and produced a rustfmt patch for `buffer.rs` and
`generator.rs`. Applying it yielded the runner's exact formatted tree
`ce0233e4e3a2f5dc0d4d32e46d897784b9f604d7`. Go needed no changes.

The CI API returned zero runs for the formatted SHA before dispatch and one
afterward. [Full CI](https://github.com/auenkr/temporal-rs/actions/runs/52873506175)
passed on attempt one with 12 successful jobs. Only `affected` skipped as
expected for `full=true`. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52873506175/job/163695437448)
reported 22 passing scenarios in each of 23 reports. All eight attempt-one
eval artifacts and both binary artifacts were unexpired and matched the SHA.

Focused evidence for [client signals](history-state-client-signals.md),
[outgoing signals](history-state-outgoing-signals.md) and [scheduler timers](schedule-selected-handover.md)
is separate from this standard matrix. The query recovery experiment
remains subject to its [documented limits](worker-batch-query-ledger.md).
