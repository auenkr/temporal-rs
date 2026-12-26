# Combined plain close and reset replay verification

`25fcb5cbe38f5e7b98119656d57d3eec3a5107b7` combines `81dc9529` (plain close
repair `e2bb0f09` plus evidence) and `15707097` (reset termination replay).
Both descend from [the blocked integration](m6-history-combined.md). Only
the workflow matrix needed manual resolution. Keep both selectors on
separate refs with `global_restore=true`. Plain close alone passed CI
51907638386 and 28/28 global cases in 51907641060. A green ordinary matrix
can miss the reset replay ordering, so retain both focused fixtures.

| Selector | Run | Passed on first attempt |
| --- | --- | --- |
| `plain_close_gap` | 51910121892 | 4/4 |
| `reset_replay` | 51910124477 | 2/2 |
| `child_cron_handoff`, one iteration | 51910118988 | 8/8 |
| SDK `application_worker` | 51910116300 | 16/16 |
| `delayed_completion` | 51910130650 | 8/8 |
| `delayed_markers` | 51910133512 | 8/8 |
| `stream_commit` | 51910136262 | 8/8 |
| `stream_mixed` | 51910139007 | 8/8 |
| `former_prefix` | 51910141755 | 8/8 |
| `divergent_reset` | 51910144605 | 8/8 |
| `reset_atomic` PostgreSQL | 51910147194 | 6/6 |
| `reset_atomic` + `reset_mysql` | 51910149967 | 6/6 |

The Rust/Rust plain-close job 160493238965 held 1048620, retained `5@2`
with winner `3@2,5@11` and observed reset 1048655 followed by ack 1048657.
Reset replay deliberately keeps a Rust reverse sender. Jobs 160493243892
and 160493244246 replayed 1048599 and 1048619 respectively before 2097179,
with exclusive watermark 2097180. Go and Rust receivers each observed the
three exact reset terminations. The new read-only path requires proof of an
already persisted post-fork termination. It cannot recover missing history.

## Global restore 51910127572

Attempt one passed 27/28, including both original failures. The `history`
job 160493255742 failed during version 2 routing. Artifact 17899991003
shows Go Matching stopping queues for NamespaceStateChange at 07:36:12.309
through .311 UTC, reloading at .313, then recording a SQL rollback during
RenewLease at .314 and InitError at .315. At .316 Rust Frontend propagated
`UpdateTaskQueue: lockTaskQueue: context canceled`. Its 64.521 seconds was
the initial poll budget. No correlation ID proves which stop canceled the
transaction. In separate run 51918674759 on `0fca6603`, job 160520519257,
pinned Go and Rust each propagated Matching cancellation in 3/3 trials
with a live caller.

Only the failed job reran. Attempt two job 160519275932 completed five events
at versions 2 and 11, and both clusters returned the completed restore job.
The SHA and assertions were unchanged. CI 51910113530 passed first attempt
with 352 scenario passes and eight Worker replacements in job 160496389922.
All 14 workflows finished green.
