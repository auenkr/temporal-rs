# Live Rust source during one displaced receiver crash

Branch `wip/m5-displaced-rust-source` starts at `52af34c60`. The paired fixture uses Rust standby History throughout, swapping only active History after the second round's repair. Frontend, Matching and Worker stay on Go `6f1263af4e13f70502187053004d4680d582e043`. The existing Go source control is Actions 52156063213. Overlapping order workflow 52159618188 was canceled.

Baseline 52159618243 at `2280735ae` failed both jobs at the first version 2 heartbeat. Rust emitted snapshots for counts 1 and 2 while the relay held the start. Go's `raw_task_converter.go` uses `LastSyncedTransition()` and updates conversion progress before acknowledgment. Rust now selects the preceding send for the same execution on the ordered peer and shard stream. It retains the ancestry, tombstone, history break, first and forced sync checks and 512-entry bound. This supersedes the acknowledgment requirement in history-standalone-outbound.md. Durable reader progress still requires an acknowledgment.

Actions 52160906028 passed at `aadc654dcb2292b23d5d4796061932210f160eaf` with the implementation in `57eca5aab`.

| Receiver | Job | Live Rust PID | Replay task IDs in order | Exclusive acknowledgment |
| --- | --- | --- | --- | --- |
| Go to Rust | 161293362082 | 23234 | 1048590, 1048592, 1048594 | 1048595 |
| Rust to Go | 161293362396 | 23189 | 1048579, 1048581, 1048583 | 1048584 |

Both jobs delivered heartbeat 3 from base 2 ahead of heartbeat 2. Exactly one SyncWorkflowState from version 2 count 1 repaired the loser through termination. With the covering acknowledgment withheld, the receiver was killed. The loser remained Completed/Terminated at record 3 before, during and after replacement. The winner's current pointer including xmin and ordered rows stayed unchanged until the original token completed it.

On stream 11 each Rust sender regenerated full count 4 snapshots for all three original slots. The relay verified the run, state, status and original heartbeat and outcome nodes before forwarding. Go's live source sent verification tasks in the control. The wire shape differs even though replay preserved both runs. This covers one receiver crash with a continuous source. It does not establish source restart, repeated crash or general concurrent stream behavior. No application write retries or deadline changes were used.

## Combined branch

[Actions 52313059871](https://github.com/auenkr/temporal-rs/actions/runs/52313059871) passed at 4512f9a28. Go→Rust receiver job 161788241520 kept Rust source PID 6416. Rust→Go job 161788240926 kept PID 6485. Both preserved the repair while down, replayed on stream 10 through exclusive 1048585 with one sync, and completed the winner with one repair. The ordered sender can use an earlier send on that stream as a mutation base without advancing durable acknowledgment. Subsequent cancellation timer cleanup was verified separately.
