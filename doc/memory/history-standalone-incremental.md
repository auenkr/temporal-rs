# Incremental standalone CHASM replication

Branch `wip/m5-standalone-incremental` starts at the preserved terminal tip `5b9568f04`. Run `namespace-smoke.yml` with `global_restore=true` and `history_case=activity_failback_incremental`. Actions 52105233701 passed on the first dispatch at bbcc485943f226c677052296e29060d9e2264385. Formatting run 52105238230 produced c6db3432d6c7cc618b946c21cbba67a28992be10. The formatted tree is covered by CI 52105340196. The control uses pinned Go 6f1263af4e13f70502187053004d4680d582e043. Only standby History changes in the Rust job. Both jobs use the same disposable PostgreSQL and loopback Admin relay design. No deadline changes or retries of failed writes.

| Evidence | Go job 161115365422 | Rust job 161115365860 |
| --- | --- | --- |
| Initial Go execution | 01a2b767-3f08-7b1c-af9e-9a614505d351 | 01a2b767-cae6-748b-9a1b-d0df8eb257c3 |
| Heartbeat 1 to 2, three nodes | 1048592 | 1048581 |
| Heartbeat 2 to 3, three nodes | 1048594 | 1048583 |
| Completion 3 to 4, four nodes | 1048598 | 1048587 |
| Same-shard marker task | 1048600 | 1048591 |
| Live marker execution | 01a2b767-4418-7503-81db-3e54dc289adb | 01a2b767-d44f-76b4-bc79-325e8045c09c |

Wait for each checkpoint's exact payload, count, attempt and source timestamp on the receiving History and a change in its persisted rows before issuing the next write. After completion, retain both databases' ordered CHASM path, metadata, data and execution record version. The relay prepends the unchanged terminal task and first heartbeat to the next same-shard marker batch. It preserves source IDs, watermarks and acknowledgements. Require delivery of the marker and compare the original execution in both databases after replay, promotion to version 2 and failback to version 11. The Rust receiver log at 12:09:24.829 and 12:09:24.831 UTC records incoming 4 and 2 against current 4. Go's externally visible state matched. The test does not distinguish where Go filtered the duplicate. Stream disconnects in the Rust artifact begin at fixture teardown after the final assertion.

The live marker itself receives two durable Go heartbeat updates before promotion. Its original token completes on the promoted owner. Both jobs retained the six exact terminal outcomes, typed replay errors and workflow duplicate observation from the terminal fixture. This tests a terminal mutation from Go and a live handoff in the same run.

Rust checks that the exclusive base belongs to local and incoming histories, that the local history is covered by the incoming history, and that the source still owns an advancing transition. A covered transition returns without a database write. Passive updates merge execution info while retaining local shard fields and untouched CHASM nodes. Unsupported gaps, divergent branches, actual node deletions, full snapshot replacement and non-activity replication remain outside this path and can block stream progress. The pair does not test arbitrary forks, recovery after disconnection, retries, timeouts, non-eager dispatch or Rust emitting incremental mutations. Rust still sends full activity snapshots.
