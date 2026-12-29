# Started workflow task flush on HistoryV2 failback

Base 4c4ff3482. Go 6f1263af4e13f70502187053004d4680d582e043 loads
mutable state before NDC processes the remote history. In
service/history/workflow/context.go, LoadMutableState persists an active
update if StartTransaction requests a flush, then begins again under the
same lock. Rust already stages the failure and reschedule in
fail_workflow_task_after_failover. The replication entry point used to
reject that staged transaction.

The Rust path checks the peer and former epoch, the local active owner,
one legacy history, the closing batch and the stored start's schedule
link. It writes UpdateCurrent under the run lock before loading again
and passing the old close to the existing branch retention logic.
No ACK on an error. The active write and retention are separate commits.

[First control](https://github.com/auenkr/temporal-rs/actions/runs/52558016164)
at 31d795708 failed on Go before Rust ran. Holding only the close left
schedule 2 and start 5 on A, but by release A already had schedule 7,
no start and one branch. A normal load can flush during failover. The
trace does not identify which caller got there first.

[Paired comparison](https://github.com/auenkr/temporal-rs/actions/runs/52559639954)
at c78c47048 passed with one build and separate PostgreSQL instances.
The relay held the real v2 start and close until A regained ownership at
v11. Read-only SQL joined current_executions and executions before
release and before public history reads. Both owners went from record 4
(next 5, schedule 2, two signals, one branch) to record 7 (next 8,
schedule 7, no start, two branches). The Rust History log identifies
the replication flush for run 01a2c293-9fb2-7dab-9b8d-238a1450b67a.
Go run 01a2c293-421a-759f-86c5-c92824851387 showed the same result.

Both clusters agreed on the first five events, then FailoverCloseCommand
at 6 linked to schedule 2 and start 5, followed by schedule 7 at v11.
Both retained 8@2 beside current 5@2,7@11. The relay withheld ACKs
past task 1048602. After cold receiver restart stream 2 retried the
start and delivered the later marker. Both cursors reached 1048624,
past Go marker 1048614 and Rust marker 1048616. The seven current
events and SQL record version stayed unchanged. Formatting diffs were
empty. The final wrapper uses manual dispatch and checks formatting.

This covers a Go sender and a single linked marker plus terminal close.
Legacy global-restore settings disable transition history and shorten
shard checkpoint intervals. No proof for buffered former-active writes,
resets, direct redrive, bundled successors, closed snapshot repair,
arbitrary commands or a crash between the two writes. The checks compare
the losing tip, not every stored losing event.
