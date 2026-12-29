# Cross-language crash recovery for ShardedWaitCatchup

[Actions 52325113436, job 161829482129](https://github.com/auenkr/temporal-rs/actions/runs/52325113436/job/161829482129)
passed at c0ad20d2aa2c02c63fde13ad50292948c30b96cf on the formatted crash
fixture 97191bf80, with Go pinned to 6f1263af4e13f70502187053004d4680d582e043.
[Artifact 18061849120](https://github.com/auenkr/temporal-rs/actions/runs/52325113436/artifacts/18061849120)
contains executor.log, rust-stop-rust-go.pb and go-stop-go-rust.pb. Both
new directions and the 78 previous checks passed. Runner formatting produced
no diff. No runtime changes were required.

| Sharded activity owners by PID | Workflow run |
| --- | --- |
| Rust 33825 → Go 33938 | 01a2bd48-c816-7d34-881a-8185ae33739b |
| Go 33938 → Rust 34045 | 01a2bd48-e799-78e0-9e29-fc958013a53d |

Both workflows ran on the same disposable namespace and dedicated activity
queue. The Go SDK driver stayed alive. Each first attempt reported an empty
heartbeat under the expected identity and made two progress reads. After
SIGKILL and process reap, the checker required a single scheduled attempt
two with a heartbeat timeout in DescribeWorkflowExecution before admitting
the other implementation. No reads occurred during the gap.

Each replacement took a fresh target snapshot of 95. Its first progress
sample reached the old target of 80. A second sample reached 95. Both
traces contained exactly one target read and two progress reads per attempt.
Each history linked one scheduled activity to the replacement's attempt-two
start with a prior heartbeat timeout and exactly one completion. Both
workflows completed without cancellation.

The process boundary covers the pinned Go SDK activity poller and the
isolated Rust Worker service. Successful progress is supplied by the loopback
fixture. No live replication, handover or default service activation occurred.
