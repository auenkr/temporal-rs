# Child transfer acknowledgement lost after the parent reply

Select `child_ack=true` alone on History direct ReapplyEvents. This extends
[the pre-notification experiment](history-reset-child-crash.md) at
`7e8723d08`. It tests a lost queue acknowledgement after a successful RPC.
It does not simulate a dropped network response. Instrumentation applies
only to the disposable server builds on Actions. Production sources,
transfer acknowledgement intervals and duplicate guards are unchanged.

[Paired job 162916156297](https://github.com/auenkr/temporal-rs/actions/runs/52645071730/job/162916156297)
at `9c70cec9a` passed all four cases and formatting.
[Artifact 18198870906](https://github.com/auenkr/temporal-rs/actions/runs/52645071730/artifacts/18198870906)
includes the trace and per-run, per-PID, per-task reply markers.

| Recorded parent | Killed History to replacement | Close task on both |
| --- | --- | --- |
| Retained | Go to Rust | 2097170 |
| Retained | Rust to Go | 3145815 |
| Deleted | Go to Rust | 4194325 |
| Deleted | Rust to Go | 5242991 |

Each child starts before two parent resets. Deleted cases use public
deletion and wait for the original row to disappear. Pause the sender
after RecordChildExecutionCompleted returns and before the transfer
executor handles the result. Require success and decode the still-present
SQL close task. Verify child completion at 5, the exact child result at
parent event 11, parent next ID 12, version 4 observed and no pending
child row. Kill History with SIGKILL while the transfer is held.

After checking the replacement executable, new PID and increased parent
shard range, require the original task to reach the same pause on the
replacement with a NotFound reply. Verify identical parent history,
version, execution info and state. Release the normal result handler.
Within 90 seconds require zero transfer rows on the child shard matching
the task ID or serialized child run ID. All four checks passed within
33 seconds of the replay reply in this run. Repeat the history and SQL
checks after cleanup and verify the child history is unchanged.

The fixture sends its explicit duplicate only after automatic replay
and cleanup. The stale first-run, initiation version, closed current and
unrelated ID reuse controls from the deletion fixture remain in place.
This demonstrates one durable result despite repeated RPCs. It does not
cover timer-driven retention or simultaneous owners. Integrate the net
delta from `7e8723d08` to exclude temporary branch activation.
