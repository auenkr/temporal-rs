# Crash between child completion and parent notification

Select `child_crash=true` alone on History direct ReapplyEvents. Base
`25ce306ce` provides the [graceful control](history-reset-child-switch.md).
Only this opt-in mode instruments the Go server build with an overlay and
the Rust runner checkout during compilation. The runner restores the Rust
file after building. No production source or default configuration changes.

[Paired job 162908109082](https://github.com/auenkr/temporal-rs/actions/runs/52642679995/job/162908109082)
at `b000776ab` passed all cases and formatting.
[Artifact 18196712709](https://github.com/auenkr/temporal-rs/actions/runs/52642679995/artifacts/18196712709)
contains the trace, per-child PID and task markers and Go refresh evidence.

| Original parent | Killed History to replacement | Original close task observed by both |
| --- | --- | --- |
| Retained | Go to Rust | 2097241 |
| Retained | Rust to Go | 3145746 |
| Deleted | Go to Rust | 4194398 |
| Deleted | Rust to Go | 5242898 |

After two resets, optionally delete the recorded parent through the public
API and verify SQL absence. Arm the child run before polling. Hold the close
executor immediately before RecordChildExecutionCompleted. Check event 5
and the exact result, completed child SQL with next ID 6, pending parent
with next ID 11, both linkage directions and the decoded transfer_tasks
close row matching the source PID marker. Require SIGKILL exit, distinct
verified replacement and advanced shard range. Require the replacement
to reach the same held task, match its SQL row and preserve child history
and parent state before releasing notifications. No manual resend causes
the successful delivery. Require the one parent result at 11, pending row
removal and unchanged SQL on exact duplicate. Deleted cases also reject
stale delivery to a closed parent and to an unrelated current using both IDs.

## Concurrent recovery and earlier failures

- [Compile failure](https://github.com/auenkr/temporal-rs/actions/runs/52637505068)
  stopped before services. GitHub denied cancellation while queued.
- [First comparison](https://github.com/auenkr/temporal-rs/actions/runs/52637558144)
  found a different marker on Go takeover. A single marker per process
  loses evidence when two close tasks reach the same boundary.
- [Separate markers](https://github.com/auenkr/temporal-rs/actions/runs/52640300425)
  showed the original and refreshed tasks. Strict child info byte equality
  failed. Go logged a terminal child refresh for this exact pair.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` can redrive the
parent's start-child task and call recoverClosedChildCompletion in
service/history/transfer_queue_active_task_executor.go. TaskRefresher
advances TaskGenerationShardClockTimestamp. In the passing retained
Rust-to-Go case generation advanced from 3145728 to 4194304 and task
4194305 reached the gate alongside 3145746. The crash comparison permits
changed child info bytes only on Go with the matching refresh log and
increased generation. The decoded relationship, parent clock, namespace,
pending bytes, parent execution info and version and full child history
remain checked. The graceful comparison still requires byte equality.

The observation proves recovery of the original transfer and one durable
outcome. It cannot identify which concurrent call won or guarantee one RPC.
Public deletion models missing state without exercising the retention timer.
Use the net delta from `25ce306ce` to exclude temporary triggers.
