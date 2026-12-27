# Open standalone activity with a missing mutation base

Branch `wip/m5-missing-mutation-base` starts at a7388acb3. Dispatch namespace-smoke.yml with `global_restore=true` and `history_case=activity_failback_missing_base`. The source is Go 6f1263af4e13f70502187053004d4680d582e043. Only standby History varies.

After initial state is durable the relay omits the first heartbeat mutation (1 to 2), preserving the sender watermark and stream. Receiver rows must remain unchanged. The next heartbeat supplies a genuine 2 to 3 mutation. No verification is injected and the relay rejects verification for the affected activity. Before completion the harness requires one Admin SyncWorkflowState from version 1 count 1 to target cluster 2, the same response base, both PostgreSQL LastHeartbeat payloads and transition 3 metadata matching the repair, and matching Describe heartbeat details, timestamp, count and attempt.

Baseline 534efe4fa run 52121042839 passed Go job 161165750735. Rust job 161165751161 stopped the stream with `standalone mutation gap or fork` at task 1048583. The activity stayed open without the two heartbeats. Go service/history/ndc/workflow_state_replicator.go requests SyncState from the last local transition when the mutation base is missing.

Rust checks the current run, owner, open state and incoming history coverage before handling a stale local base. It drops the run and current-pointer leases before the RPC. The returned artifact goes through normal passive apply with recursive repair disabled. The receiver rechecks coverage of the incoming transition before acknowledging. Closed-run conflicts and divergent histories remain outside this work.

Actions 52121258879 passed at a2eb9667e35821fa938b4bbfab5610e1af019cf9. Go job 161166460555 withheld task 1048581. Rust job 161166460736 withheld 1048608. Both repaired directly from count 1 to 3. Rust logged repair for run 01a2b7e4-3ee9-7604-9d43-f0dec30e99bc and ignored covered counts 4 and 2 at count 4. The duplicate terminal and stale heartbeat preceded a same-shard barrier. Both databases retained their ordered CHASM rows and db_record_version through replay and failback. This is an injected omission with intact source state, not a transport disconnect.

The same code passed activity_failback_lost_sync in 52122635994, Go job 161170831256 and Rust job 161170831527. No deadlines or application retries changed.
