# History shutdown with a scheduler watcher

Run 52451934666 at 11c87be93, December 29 UTC. In each candidate's
`rust_history-logs/07-history-rust.log`, membership changed in the same
millisecond as SIGTERM. The Go worker logged EOF after GOAWAY at the first
shard stop, then reported a PollMutableState error for target one.

| Replacement | Artifact | Signal | Worker EOF and first shard stop | History stopped | Poll error |
|---|---|---|---|---|---|
| Rust → Go | 18117311635 | 05:12:10.724 | 05:12:12.725 | 05:12:12.730 | 05:12:12.773 |
| Rust → Rust | 18116058933 | 05:12:11.844 | 05:12:13.846 | 05:12:13.849 | 05:12:13.888 |

Earlier Rust stops in the same two lanes took 5 and 6 ms from signal to
History stopped. The launcher sends SIGTERM and waits for cmd.Wait, with
a 60 s failure bound. Its shutdown probe applies to Matching only. The
two seconds elapsed inside History, before shard release. These logs do
not enumerate every open RPC.

Go service/history/service.go stops the controller before GracefulStop.
In service/history/api/get_workflow_util.go the lifecycle signal returns
the validated response. Rust waited for gRPC before closing shards, and
the mutable-state wait only watched workflow events and its deadline.
Either change alone leaves a blocked poll. The fix stops the controller
after eviction in History drain and listens for shard shutdown after
subscribing and releasing the workflow lease. It returns the snapshot
without a new load on the closing shard. Ordinary notifications still
reload under the original deadline. The generic 2 s grace stays intact.

Shutdown overlaps the existing wait to wake. Do not add exit duration
to recovery time or infer that shortening it resolves the strict 30 s
misses. The original verdicts and outage anchors remain in force.

## Focused comparison

Run 52455668070 at 2fb2f6c40, job 162272161380, artifact 18118068977.
The isolated worker overlay recorded the existing PollMutableState call
without starting another RPC. Both in-flight target-one polls returned
OK, Running, next event 3, with the target run ID from the pre-stop SQL
check. Both later returned Completed, next event 6 for that same run.

| Origin → replacement | Target run prefix | Poll returned UTC | Process exited UTC |
|---|---|---|---|
| Go → Go | 01a2c04b | 05:34:51.114038 | 05:34:51.175246 |
| Rust → Go | 5d409079 | 05:39:39.902321 | 05:39:39.921167 |

Rust logged stopping at 05:39:39.901 and stopped at .908, about 20 ms
to process exit. The previously observed 2 s stall disappeared. Both
lanes **failed** the strict SQL lookup (30.000868 s and 30.000916 s).
Both drained with one callback, two targets and two completions.
This confirms the shutdown change only. No deadline or retry adjustment.

Job 162272160785 passed the shard-loss snapshot and caller deadline
tests (2/2), then failed rustfmt on the snapshot assignment. The exact
format correction passed 52456530594. Pick 608e45c60 then e386c1ba0
and this note. Omit the probe, caller and cleanup commits. No scheduler
fixture dependency for the production change.
