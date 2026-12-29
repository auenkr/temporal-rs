# WaitReplication with simulated progress and live heartbeats

Follow-up to [single-cluster failure coverage](worker-wait-replication-live.md)
on `03018b0c4`. Go pin `6f1263af4e13f70502187053004d4680d582e043`.
The fixture uses disposable GitHub Actions PostgreSQL, Go Frontend and
Matching and one Go or Rust History process. The system Worker service
stays off. Both probe workers check the ID and random description of
`evals-migration-wait` before polling. No stock namespace, external cluster,
remote registration, actual replication or handover participates.

## Simulated input

Only the activity's GetReplicationStatus dependency is replaced. The
[recording fixture](worker-wait-replication.md) supplies one shard with
maximum 10, acknowledgement 7 and visibility timestamps 20 and 10 ns.
The minimum is 7, but the gap of three tasks exceeds two and the time
gap of 10 ns exceeds 9 ns. The second response acknowledges 10. Each
provider checks the filter and caller and must make eight reads for four
sequential runs. Each second response waits for its own release file.
The string remote is a fixture key with no endpoint.

## Live path

The driver sends a workflow to its own queue and disables eager delivery.
It schedules one activity per run, with a single attempt, through Matching.
Classic and sharded names run on the default queue and on their respective
dedicated queues in the disposable namespace. Both use the actual wait
loop, SDK heartbeat path and real completion RPC.

Before releasing the successful status, require a started activity with
the expected Worker identity and a heartbeat strictly after start. Compare
DescribeWorkflowExecution with the persisted ActivityInfo timestamp in
PostgreSQL through a SELECT-only role. Both must have zero heartbeat
payloads. After release, check the linked scheduled, started and completed
events, workflow completion, no pending activity and no remaining SQL
activity row. The final database check also covers replication tasks and
their DLQ. Equality across runs compares the route, attempt, heartbeat
payload count and event counts. Timestamps are compared within each run.
RPC multiplicity, retry and recovery after a crash remain outside the test.

## Verified evidence

[Actions 52528225591](https://github.com/auenkr/temporal-rs/actions/runs/52528225591)
passed on `da975bd8698a35f1e5e472197f5cb5dc68ae5fa2` after runner formatting.
Artifact 18148387225 includes the per-run timestamps, normalized traces,
server logs, release markers and formatting patch applied in the follow-up.
All 16 workflows (two Workers × two History implementations × four routes)
passed the durable heartbeat check before simulated catch-up. All normalized
traces matched byte for byte. Each row recorded attempt one, zero heartbeat
payloads and exactly one schedule, start and completion. Both final database
checks found zero activity rows, replication tasks and replication DLQ rows.
The changes are fixture-only and need no runtime pick.
