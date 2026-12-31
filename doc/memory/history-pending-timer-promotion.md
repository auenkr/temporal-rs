# Pending workflow timer during lagged promotion

Select `timer-promotion` in history-state-backfill.yml.
[Actions run 52971623347](https://github.com/auenkr/temporal-rs/actions/runs/52971623347)
at 30036d1e8 passed Go → Go, Rust → Go, Go → Rust and Rust → Rust
plus 27 focused Rust tests. No service changes were needed.

The first v1 task starts a 20-second workflow timer at event 5 and forces
schedule 6. Poll the second task on the old owner but deliver only the
three original batches through 6 to the standby. Its database must contain
one timer linked to 5 with the original deadline. Open the reverse stream
before promotion so the reader observes the first v2 write.

After both History services observe ownership change, the former owner's
completion must return FailedPrecondition. Start 7 and complete 8 on v2
while the timer remains pending with unchanged expiry. Require one fire
at 9 at or after that expiry, linked to 5, and schedule 10. Complete the
follow-up and reject duplicate completions for both v2 tasks. The live
stream must carry events 7–13 in order and acknowledge beyond the closing
task. Require identical full histories, next event 14 and no timer rows
in either mutable state.

This isolates History by recording the promoted workflow task starts
directly. It verifies logical timer effects and automatic replication
after promotion. It does not count physical queue attempts, test Matching
redispatch on v2, or cover a timer already overdue at promotion.

## Overdue timer with the original firing withheld

Select `timer-overdue`. Let v1 fire a five-second timer and start the
resulting workflow task. Replicate only through TimerStarted at 5. The
standby must still hold the original deadline when promoted. Reject the
old task completion and require v2 to fire at 6, schedule at 7 and close
at 10. Reject duplicate completion. Require automatic convergence and a
covering ACK before replaying the three winning batches on the passive
peer. Recheck exact history and absence of pending timers after replay.

[Baseline](https://github.com/auenkr/temporal-rs/actions/runs/52973101960)
showed both Rust former owners stalled with eight local events after the
stream delivered the competing firing and schedule. 43d9e2ab3 permits
replacement of a matching timer firing followed by a scheduled and
started task. It checks the shared timer ID, start event and deadline
before applying the higher-version firing. The existing ownership,
ancestry and buffered-event checks still apply.

[Verification](https://github.com/auenkr/temporal-rs/actions/runs/52974424918)
passed all four pairings and 27 focused Rust tests. There is exactly one
logical firing in the converged ten-event history. Each owner fired on
its own branch before reconciliation. This does not establish exactly-once
worker execution or cover a completed task on the displaced branch.
