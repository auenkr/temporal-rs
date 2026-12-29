# History SIGKILL after reset update acceptance

[Actions 52589341590, job 162726440645](https://github.com/auenkr/temporal-rs/actions/runs/52589341590/job/162726440645)
passed at `cabe093ec` over `7a40434e0`. Manual **History direct ReapplyEvents**
input `accepted_crash=true` selects the crash boundary for both SDK cases.
It includes the two direct worker baselines. Leave it off and select
`sdk_swap=true` for the separate graceful admission boundary. Original
push filters restored. This run checked 34 direct RPCs, 20 admission,
4 acceptance and 8 completion SQL snapshots, two replays and formatting.

The SDK handler waits for a matching release signal. Public history must
end at acceptance 9. SQL must have exactly one accepted update at 9, next
event 10, no pending workflow task. The fixture verifies the History binary,
kills only that child, waits for SIGKILL status, then launches the other
implementation. The replacement must have a distinct PID, the expected
executable, a higher shard range and identical serialized execution info
at the original row version. The SDK worker, Go Frontend and Matching stay up.

| History | Reset run | Range | Result |
| --- | --- | --- | --- |
| Go to Rust | 4da7db02-78e7-475b-b64b-dc39a3c091c8 | 2 to 3 | held-RUST_SERVER/1 |
| Rust to Go | ead5d316-2377-47ad-b301-392a6a13fd1f | 3 to 4 | held-GO_SERVER/1 |

A fresh remote event for the same accepted ID left SQL version 5 unchanged
on each successor. Release signal 10 drove task 11–13 and completion 14
referencing acceptance 9. The single SQL completion pointer was 14 in
batch 13. A further remote duplicate and public UpdateWorkflowExecution
retry preserved history and SQL version 8 and returned the original
outcome. Both open histories replayed with the Go SDK. The terminated
base histories remained unchanged.

Only History was lost. This does not cover simultaneous worker loss or
a crash during the completion transaction. No runtime changes.
