# Reordered heartbeats on a displaced activity

Base `c68ea2c02`, Go `6f1263af4e13f70502187053004d4680d582e043`.
Run `history-displaced-order.yml` to vary only the original active History.
The two real heartbeat payloads have different details and counters. The
relay exchanges their sync attributes and versioned transitions, not task
IDs, watermarks or priority: Go's task tracker filters descending IDs.
This tests artifact order 1,3,2,4, not a network reordering of whole frames.

In `52145030219`, the Go control checkpointed inactive run 3 then 2 and
already had Completed/Terminated at record 3 with the second heartbeat,
not the ordered fixture's Zombie/Running. The termination frame was held.
Rust instead disconnected on `unsupported noncurrent activity update` at
17:37:06 UTC on shard 4 and missed the original stream checkpoint.

The repair only handles an ahead-of-local mutation base on an otherwise
compatible displaced zombie. Release both leases, fetch source state via
the verification repair path, and require coverage of the incoming tip
before returning to the stream. A second gap during repair fails rather
than recursively fetching. No application retries or fabricated acks.

Passing pair `52146729572` at `0314907b4` (Go job `161248002573`, mixed
job `161248003040`). Slots and observed same-stream checkpoint:

| Original History | Promotion | Slots | Ack | Record 3 before terminal release |
|---|---|---|---|---|
| Go | 1 to 2 | 1048608,1048610 | 1048611 | Completed/Terminated |
| Go | 2 to 11 | 1048581,1048583 | 1048584 | Completed/Terminated |
| Rust | 1 to 2 | 1048595,1048597 | 1048598 | Zombie/Running (snapshots) |
| Rust | 2 to 11 | 1048581,1048583 | 1048584 | Completed/Terminated |

Go sent count 3 from base 2 to Rust on failback. Before terminal release,
the receiver had the exact latest heartbeat and conflict outcome. Covered
terminal replay did not change CHASM rows or record version. Both cells
kept the winner's current pointer including xmin and running rows stable;
explicit and implicit reads agreed, the original winning token completed,
and both pairs were checked after failback. No claim about Rust outbound
incremental gaps, missing starts, equal versions or restart durability.
Actions `52148846567` passed gofmt and rustfmt after wrap-only `857d507bc`.

## Cold receiver after repair, before upstream acknowledgment

M2 picks on `22a1d8513` are `7fb3066ee` then
`0d52489511c246a878f0dcdff5c2804080e099f2`. Apply both together.
[Actions 52152966169](https://github.com/auenkr/temporal-rs/actions/runs/52152966169)
passed the cold pair and warm controls 161267953141 and 161267953435.
Dispatch `history-displaced-order.yml` for all four. No production change.

The missing-initial fixture (`017a86ae6`, run 52117333563) withholds the
start and repairs an absent run from a nil base. Here the receiver already
has a displaced run at version 2/count 1. On failback to version 11, the Go
source sends the count 3 mutation ahead of count 2 in monotonic slots. The
receiver requests SyncWorkflowState once from base 2/1 targeting cluster 1.
While the terminal frame is held, the relay withholds acknowledgments covering
either heartbeat, reports the one covering both and waits for disconnect
without forwarding it. Before SIGKILL require the second heartbeat, exact
conflict Outcome, Completed/Terminated and db_record_version 3. Recheck the
ordered CHASM metadata/data and record version while down. Only the original
active History restarts, using the same verified executable and database.

| Receiver | Job | PID | Streams | Blocked exclusive | Replayed verification IDs for 2/2, 2/3, 2/4 | New exclusive |
| --- | --- | --- | --- | --- | --- | --- |
| Go | 161267953305 | 6047 → 6707 | 1 → 6 | 1048584 | 1048581, 1048583, 1048587 | 1048590 |
| Rust | 161267953496 | 6384 → 6975 | 2 → 5 | 1048595 | 1048592, 1048594, 1048598 | 1048599 |

Each receiver covered all three original task IDs on a new stream without a
second sync. Repaired rows stayed identical at record 3. Winner pointers
including xmin and running rows survived, implicit and explicit reads agreed,
and the original winning token completed. Both rounds were checked again.

[First run 52150491387](https://github.com/auenkr/temporal-rs/actions/runs/52150491387)
reached durable replay on both receivers but the opposite-direction observer
mistook older outbound tasks for the winner's completion. Restart reconnects
both directions. The observer now forwards already seen run/task/version/count
identities unchanged without reordering or queuing them as new expectations.
This tests same-binary PostgreSQL restart after a specific mutation gap. The
replay consists of verification tasks, not retransmitted mutation bytes.
