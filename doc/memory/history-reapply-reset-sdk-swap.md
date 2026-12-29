# SDK delivery after History replacement at reset admission

[Actions 52587971288, job 162721724255](https://github.com/auenkr/temporal-rs/actions/runs/52587971288/job/162721724255)
passed at `1436db662` over `66f0be274`. Manual **History direct ReapplyEvents**
input `sdk_swap=true` enables remote updates and both worker-protocol baselines,
then adds two SDK cases in the same disposable Actions cluster. Go Frontend
and Matching remain up. Only History is stopped with SIGTERM and replaced.
The job checked 32 direct RPCs, 20 admission SQL snapshots, 8 completion SQL
snapshots, two SDK replays and formatting. Remote close was off.

The original owner terminates a fresh workflow and resets it through a
remote acceptance. Before any worker polls, the fixture verifies admission
event 5 and pending task 6. It records the current reset run's serialized
execution info, row version and shard range. After verifying the replacement
executable and reading the same run, it requires a new PID, higher range,
identical execution info, row version 3 and next event 7.

| History | Reset run | Range | SDK handler result |
| --- | --- | --- | --- |
| Go to Rust | deda383f-ad3f-417d-a2cb-88d83ee0fec2 | 2 to 3 | before-RUST_SERVER/1 |
| Rust to Go | aa91b175-5fe9-4d72-b348-4b7719e5781f | 3 to 4 | before-GO_SERVER/1 |

After replacement a duplicate with a fresh source event ID precedes worker
startup. The Go SDK handler returns the decoded payload and invocation
count. Each history had one acceptance at 9 referencing 5 and one completion
at 10 referencing 9. SQL recorded one update in completion batch 8, with
no pending task. Another remote duplicate and a public UpdateWorkflowExecution
retry returned the original outcome with unchanged history and row version 5.
The SDK replayed the open workflow history. The terminated base was unchanged.

This covers graceful replacement before first delivery. It does not cover
an abrupt crash, a worker already processing the task, or a restart between
acceptance and completion. No production changes. The final follow-up restores
the original push filters.
