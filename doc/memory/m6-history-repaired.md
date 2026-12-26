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

Attempt one failed in `history` job 160493255742 after version 2 routing
converged. Artifact 17899991003, `standby-peers.log`, records the Go Matching
SQL UpdateTaskQueue rollback at 07:36:12.314 UTC. Two milliseconds later
`standby-rust.log` shows Rust Frontend propagating `UpdateTaskQueue:
lockTaskQueue: context canceled` with 64.521 seconds remaining on the poll.
The logs establish the failed call, but do not identify who canceled it.
