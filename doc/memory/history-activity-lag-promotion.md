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

## Delayed checkpoint after replacement progress

Select `activity-delayed`. Keep the forward Admin stream open after its
ACK covers checkpoint 1. Hold the original SyncActivity frame for checkpoint
2 and its watermark. Verify the run, scheduled event 5, started attempt 1,
version 1 and exact source database heartbeat time before promotion. The
source has acknowledged checkpoint 2 locally while the standby still has 1.

After timeout, attempt 2 resumes from 1 and persists checkpoint 3. Release
the original frame, require a covering ACK, then retry the old heartbeat
and completion token. Both return NotFound on the new owner. The complete
persisted ActivityInfo remains equal to the checkpoint 3 snapshot.

[Run 52982333056](https://github.com/auenkr/temporal-rs/actions/runs/52982333056)
at edba46b69 passed all four Go/Rust combinations with a 12-second heartbeat
timeout. All acknowledged task 1048617 at 1048618 or higher, converged on
11 events and preserved one keyed effect across two attempts. No production
change was needed. In [the initial 20-second comparison](https://github.com/auenkr/temporal-rs/actions/runs/52981187202)
Go → Rust ended with EOF before a covering ACK was observed. The cause
remains unknown. The shorter run establishes live late-delivery handling,
not recovery from a disconnected stream.
