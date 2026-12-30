# Downstream tasks after replay of the first active refresh

Manual worker-restore-live.yml path `lag-effects` extends 2ddff427b. [Actions 52647276230](https://github.com/auenkr/temporal-rs/actions/runs/52647276230/job/162923576244) passed at ba80725ab against pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18197888407](https://github.com/auenkr/temporal-rs/actions/runs/52647276230/artifacts/18197888407) has lifecycle logs under go-go, go and rust respectively. Each arm used fresh disposable PostgreSQL databases and the existing lag and heartbeat-timeout gates. Only the scoped Worker implementation changes. History, Matching and Frontend are Go. No stock guard or runtime change.

Active SQL AFTER INSERT triggers copied committed transfer, visibility and Matching task rows before queue cleanup. The fixture decoded the protobufs and matched namespace UUID, workflow ID and run UUID. It switched phase before restore submission and again at the durable zero-page checkpoint before killing the first Worker. The queue was unpolled until both clusters converged and the ten-second follow-up ended.

| Worker order | Replayed run | Transfer IDs in seed, original and successor order | Seconds |
| --- | --- | --- | --- |
| Go to Go | 01a2c466-94b7-7836-a3f2-e76acec57f5a | 1048580, 1048583, 1048586 | 171.79 |
| Go to Rust | 01a2c469-3aa2-79da-8a0e-6ce27e2845bc | 1048599, 1048628, 1048637 | 171.55 |
| Rust to Go | 01a2c46b-deed-79a0-8d53-08e138cf6723 | 1048594, 1048598, 1048599 | 180.89 |

All three arms produced the same counts. The first refreshed execution (transport-2) had three transfer inserts and three Matching inserts for scheduled event 2, plus one visibility start and two visibility upserts. Each other execution had two transfer and two Matching inserts, one visibility start and one upsert. Per arm each category had seven rows, comprising three seed rows, three ordinary refreshes and one extra replay. Matching task numbers can repeat across queue partitions. Count committed inserts, not distinct numeric IDs. Exact transfer phases are asserted. Matching counts and visibility multiplicities are observed in the logs, with presence checks in the fixture.

The extra tasks produced no duplicate workflow transition. Three public polls returned three distinct runs with started event 3. Each completion produced exactly the five contiguous public events WorkflowExecutionStarted, WorkflowTaskScheduled, WorkflowTaskStarted, WorkflowTaskCompleted and WorkflowExecutionCompleted. Both databases agreed on the completed current run, next event ID 6 and one closed visibility row for every tuple.

This measures active task generation before polling and the resulting public history and SQL state. It does not prove physical queue drain, count standby task inserts, cover external application side effects or establish general exactly-once delivery.
