# Accepted update failover with replication lag

Focused [Actions run 52951191883](https://github.com/auenkr/temporal-rs/actions/runs/52951191883)
at 8ec0b17f1 passed pinned Go → Go, Go → Rust, Rust → Go and Rust → Rust,
plus 27 focused Rust tests. Select `update-failover` in history-state-backfill.yml.

The shard-one relay withholds live replication. Deliver v1 events 1–2, 3,
and 4–6 to the passive History service. Its database must contain acceptance
5 and scheduled task 6 while the active already has task start 7. Promote
the passive namespace to v2 and wait for both namespace views. Directly
record task start 7 on the new owner and construct the token as Matching
does. The accepted request must never be sent again on this task.

The original owner's token completion returns FailedPrecondition and its
database still points to acceptance 5 with next event 8. The new owner
completes the update at 9 in batch 8 and closes at 10. Repeating that task
returns NotFound. Before and after replay, polling without a run ID resolves
the original run and expected result, with exactly one durable update.
The original six events survive intact and events 7–10 all carry v2.

No service divergence surfaced. This isolates History ownership and completion.
It does not exercise Matching redispatch, late conflicting branch reconciliation,
failback, or recovery when acceptance itself has not replicated.
