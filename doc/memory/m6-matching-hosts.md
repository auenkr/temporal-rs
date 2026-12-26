# Two simultaneous Matching processes

Run evals.yml with scenario `matching_hosts` and iterations 1. The first Matching host uses gRPC 7235 and membership 6935, the second 7335 and 7035. Frontend, History and Worker remain Go. Each pair gets fresh PostgreSQL databases. The Go Frontend must see two members, then one after the peer is killed. For the default zero spread, `ListTaskQueuePartitions` hashes each displayed key directly, while actual routing hashes `namespaceID:rpcName:taskType`. Query both resolvers with the latter as a synthetic root name. Check actual Frontend loads with direct `OnlyIfLoaded` probes on each process, including rejection on the non-owner.

Initial all-Go 51931808315 job 160562299964 artifact 17906317890 had estimates [10,11,18,9] then [10,0,0,0] after the peer died, even after 30 seconds. The acquired partitions can report zero. Check raw task rows before and after takeover and decode namespace, workflow, run and task IDs. Keep the initial estimate assertion and the post-takeover local ownership checks.

608360ae run 51934097248 job 160569554460 passed on the first attempt. The stored counts in partitions 0 through 3 were unchanged across SIGKILL.

| Survivor | Killed | Stored before and after | Estimate after |
|---|---|---|---|
| Go | Go | 14,13,13,8 | 14,0,13,8 |
| Rust | Rust | 14,11,14,9 | 14,0,14,0 |
| Go | Rust | 10,16,10,12 | 10,0,10,0 |
| Rust | Go | 13,10,13,12 | 13,0,13,0 |

All 192 workflows returned their own exact expected result and had one completed workflow task each. This covers normal unversioned workflow queues with a surviving root and a lost child owner. The test uses the default four partitions and does not cover spread routing, sticky queues or partitioned networks.
