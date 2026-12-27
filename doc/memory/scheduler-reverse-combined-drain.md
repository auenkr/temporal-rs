# Combined terminal scheduler callback regression

Isolated `t3/history-scheduler-combined-drain` on cancellation `ec122d539`.
The cancellation and natural timeout probes passed separately in runs
`52139006948` and `52144091418`. Those are not evidence for the merged tree.

After cancellation Rust `493b82494`, use `54770da93` instead of reapplying
`1f28d85f7`. It preserves both internal callback mappings, one close guard
for Failed/Canceled/TimedOut, and terminal-only timeout preparation. After
cancellation eval `8ac6355bc`, `279d2dc6f` adds the natural timeout directly
to the same loop. No timeout-only selector, extra build or retry successor.

One release comparison runs Completed, Failed, Canceled and TimedOut on
separate schedules in each lane: pinned Go restarts, then Go → Rust → Go
History with Go peers. Each case must pass first-attempt callback delivery,
the exact close outcome, full invoker checks, ordered two-target BUFFER_ALL
drain and stable ownership across handback. The one-minute run timeout,
one-hour execution limit and three-minute scenario budget are unchanged.

Actions `52148014131` at `97b9865e4` passed `scheduler_to_workflow_drain`
with one iteration per lane: pinned Go 139500.9 ms, mixed History 146146.9 ms.
Both completed all four outcomes within the original scenario budget.

## M2 handoff

From failed-blocker base `a548d76a5`, take only missing changes in order:
`8ac6355bc` (cancel eval), `493b82494` (cancel Rust), `54770da93` (combined
timeout Rust), `279d2dc6f` (four-case eval). If cancellation is present,
only the last two are needed. If both Rust fixes are already reconciled,
compare against `97b9865e4` and skip equivalent production changes. Do not
stack `54770da93` on `1f28d85f7` or duplicate the isolated `01b954751`
timeout fixture. Omit all branch triggers, including `97b9865e4`.
