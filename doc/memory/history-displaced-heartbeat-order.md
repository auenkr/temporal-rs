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

## Cross-language replacement after repair

On `7c48d2610`, pick `5fdedfec5` and `3787b5fd1` together from `wip/m5-displaced-repair-swap`. Actions `52156063213` passed at `3787b5fd11b31fc5ae60aa36bc2dfee2c45dace7`. The `displaced-swap` pair replaces only the original active History at failback to version 11, after one successful SyncWorkflowState from base 2/1 and before the relay forwards a covering acknowledgment. The source and remaining peers stay Go. The harness verifies both executables and a changed PID against the same configuration and database.

| Receiver | Job | PID | Stream | Blocked exclusive | Replayed task IDs for 2/2, 2/3, 2/4 | New exclusive |
| --- | --- | --- | --- | --- | --- | --- |
| Go → Rust | 161277918937 | 6304 → 6931 | 6 → 10 | 1048596 | 1048593, 1048595, 1048599 | 1048602 |
| Rust → Go | 161277918766 | 7405 → 8041 | 7 → 9 | 1048584 | 1048581, 1048583, 1048586 | 1048588 |

While down, PostgreSQL retained the displaced execution's exact second heartbeat, conflict Outcome, Completed/Terminated state and record 3, plus unchanged ordered CHASM rows. The running winner's current pointer including xmin and its rows matched the pre-release snapshot. After replay, those checks passed again with implicit and explicit winner reads. The original winner tokens completed runs `01a2b8e2-1a9b-7d7e-8aac-30a4489edecf` and `aba032e7-1489-4cc9-9645-8fdc2fadc60c` respectively. Both rounds were rechecked on both cells and the repair count remained one through completion. Same-language cold controls 161277918799 and 161277918838 and warm controls 161277918568 and 161277918776 passed.

In `52154614022` Go → Rust and Rust → Rust passed inbound repair replay but the outbound observer queued an old version 1 terminal snapshot as the next winner event. A restarted Rust sender can regenerate earlier task IDs from current persisted state. For changed-count replay, the observer now requires a known run/version/task slot, a full first-round terminal snapshot with Outcome at transition 1/4 and matching original Outcome data. It forwards the frame unchanged. In `52156063213` Go → Rust exercised this for slots 1048579, 1048581 and 1048583. No production changes or application retries. This covers an existing displaced run, one receiver crash and a live Go source. It does not establish sender replacement during repair or missing-start recovery.

## Combined M2 receiver verification

Actions 52290184869 passed all six warm, cold and swap comparisons at
2302f86121f34f92328b5353651d932e9135807b. Go→Rust job 161711592962
replayed on stream 12 through exclusive watermark 1048590. Rust→Go
job 161711593069 used stream 6 through 1048589. Both observed durable
repair while the receiver was down, one sync after replay and one
repair through winner completion. The manual workflow keeps all three
fixtures together without adding a general push trigger.

## Two receiver crashes before upstream acknowledgment

`wip/m5-displaced-repair-repeat` extends `711a048c2`. The earlier `displaced-swap` fixture stops after one crash. The focused `history-displaced-repeat.yml` calls only the new `displaced-repeat` pair. Actions `52157267940` passed at `77673744ea6c79efd3287b5b9a3a7bbddbcf07f0` with Go `6f1263af4e13f70502187053004d4680d582e043`. Pick `02b205a27` then `77673744e`. No production changes.

After repair from version 2 count 1 the relay blocks the first covering heartbeat acknowledgment. Kill and reap the original receiver. On the first replacement's stream, withhold even partial acknowledgments covering the first heartbeat until all three original verification task IDs have appeared in order. Block the acknowledgment covering termination too, check the database, and kill and reap that replacement. Only the returning receiver may acknowledge those three tasks upstream. Each replacement uses the same database and configuration with a new PID and verified executable. The relay counts repair attempts before validation and forwarding.

| Receiver | Job | PIDs | Streams | Blocked exclusives | Verification IDs on both replay streams | Final exclusive |
| --- | --- | --- | --- | --- | --- | --- |
| Go → Rust → Go | 161281728109 | 25516 → 26202 → 26241 | 5 → 11 → 15 | 1048611, 1048613 | 1048608, 1048610, 1048612 | 1048617 |
| Rust → Go → Rust | 161281728139 | 23682 → 24290 → 24355 | 4 → 6 → 11 | 1048584, 1048588 | 1048581, 1048583, 1048587 | 1048588 |

Both runs retained the second heartbeat, exact conflict Outcome, Completed/Terminated record 3 and ordered displaced CHASM rows through both outages. The winner's pointer including xmin, running rows and record version were unchanged. Implicit and explicit winner reads agreed after replay. The original tokens completed `01a2b8f3-538f-703f-a8b9-4f6c0fcaaeb4` and `bc56ebdd-97a9-4d21-8875-2bc9773b372f` respectively. Each pair observed one repair through completion and rechecked both rounds on both cells. The final exclusive may equal the preceding blocked value, so require a distinct replay stream. The source remained live Go. No sender crash, missing initial state or third receiver crash was tested.

Combined M2 Actions 52293609303 passed both repeated crashes at
b95d78996. Rust → Go → Rust job 161722926951 finished on stream 12
at exclusive 1048589. Go → Rust → Go job 161722927200 finished on
stream 14 at exclusive 1048590. Both logged durable repair during
each outage and exactly one repair through winner completion.
