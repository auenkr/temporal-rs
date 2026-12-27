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
Combined result pending. Omit isolated branch triggers from M2 picks.
