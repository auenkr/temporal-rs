# Lost standalone full-state response

Branch `wip/m5-lost-sync-response` extends 88b595c0e. Dispatch namespace-smoke.yml with `global_restore=true` and `history_case=activity_failback_lost_sync`. The promoted source and other peers use Go 6f1263af4e13f70502187053004d4680d582e043. Only receiving History changes.

The relay drops the initial replication frame and obtains a successful full snapshot from Admin SyncWorkflowState. It returns Unavailable before downstream SendMsg on the first response only. Both times it requires an absent transition base, target 1, matching run, unchanged source rows and no receiver execution or CHASM rows. The second snapshot must equal the first by protobuf comparison. The application issues no retries and the original deadlines remain in force.

Run 52119098642 caught a fixture issue. A watermark on another shard could trip the guard because task IDs overlap across streams. Scope the comparison to the verification stream and release the relay mutex before SendMsg. The first failure alone cannot establish premature acknowledgement.

Actions 52119206375 passed at 71c51545d779e0d5663cf2fc9d5ac263cbb40b88.

| Receiver | Job | Task | Verification streams before crash | Blocked exclusive ack | History PID change | Duplicate stream |
| --- | --- | --- | --- | --- | --- | --- |
| Go | 161159927051 | 1048612 | 9 | 1048613 | 23163 to 23842 | 10 |
| Rust | 161159926753 | 1048595 | 5 then 6 | 1048596 | 23264 to 23936 | 9 |

Go requested state twice on one verification. Rust stopped the stream before acknowledgement on the injected error, then received the same verification on a new stream about two seconds later. The Rust log recorded repair of transition 1 and coverage of transition 1 after restart. Both receivers made exactly two sync requests through duplicate replay. After blocking the covering acknowledgement, the test killed History, checked durable rows while down and restarted it against the same PostgreSQL database. Duplicate verification left ordered CHASM rows and db_record_version unchanged on both sides. Both passed pressure, heartbeat, completion and failback checks.

No production change was warranted for this durable behavior. The observed stream recovery paths differ. Coverage is one transient unavailable response for an eager eventless first attempt with an intact source. Persistent failures, divergent history and database loss are outside this case.
