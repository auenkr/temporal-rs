# Heartbeating workflow activity during lagged promotion

Select `activity-lag` in history-state-backfill.yml.
[Actions run 52979871911](https://github.com/auenkr/temporal-rs/actions/runs/52979871911)
at e2bd06bb4 passed all four Go/Rust History pairings and 27 focused
Rust tests. No service changes were needed.

Use a workflow activity with a 20-second heartbeat timeout, a one-minute
start-to-close timeout and two attempts. Stop the live forward stream
after its ACK covers checkpoint 1. The original poller writes an effect
and records checkpoint 2. Before promotion require the same started
attempt on both peers, checkpoint 2 on the old owner and 1 on the standby.

* Before the replicated heartbeat deadline the demoted History service
  rejects the original token's heartbeat and completion with FailedPrecondition.
  Its persisted activity info remains unchanged.
* After heartbeat timeout, Matching delivers attempt 2 with checkpoint 1.
  The timeout cause is Heartbeat. The promoted owner rejects both writes
  from the old token with NotFound and preserves the replacement's state.
* Attempt 2 persists checkpoint 3 and completes once. Duplicate completion
  returns NotFound. Automatic reverse replication converges through event
  11 with one recorded activity start and completion and no pending rows.

The two poll handlers append separate synced writes. A shared run key
published by atomic hard link retains only the original value. The fixture
has one activity per run. A heartbeat acknowledged locally can be newer
than the checkpoint recovered on promotion. Work after the last replicated
checkpoint can therefore repeat. This test uses explicit poll and History
RPCs and a shared filesystem. It does not replay the withheld checkpoint
later or simulate host failure.
