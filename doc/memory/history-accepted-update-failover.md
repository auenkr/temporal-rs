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

## Failback after reverse catch-up

Select `update-failback` to hold both live shard-one streams. After the v2
close, the original database still has acceptance 5 and the losing v1
task start 7. Deliver v2 event 7 and batch 8–10 twice via ReplicateEventsV2
with the v1 prefix through 6. Both passes must reproduce the exact winning
history. Return ownership and prove a fresh local v11 write on shard one.
The demoted v2 owner must reject its token with FailedPrecondition. The
returned owner rejects its original v1 token with NotFound. Both databases
retain one completion at 9 in batch 8 and both current-run polls resolve
the same run and outcome.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52952374677)
found NotFound on both demoted Rust receivers. Pinned Go checks GetActiveNamespace
before task lookup in service/history/api/respondworkflowtaskcompleted/api.go.
58299f6b1 applies the same ownership check before Rust loads the workflow.
[Verification](https://github.com/auenkr/temporal-rs/actions/runs/52953385180)
passed all four pairings and 27 focused Rust tests. Failback before reverse
catch-up and automatic stream redelivery remain outside this comparison.
