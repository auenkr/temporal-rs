# DeleteActivityExecution on standalone activities

Base `be268a7e4`. Pinned Go `chasm/lib/activity/handler.go` sends namespace, business ID and optional run ID to CHASM DeleteExecution with reason `Delete activity execution`. A running active execution terminates and queues the delete in one update. Closed or standby executions take the existing direct enqueue path. A successful RPC acknowledges scheduling, so verify physical removal separately.

The Rust handler uses the existing CHASM deletion path with the activity archetype. Its active termination shares the stored activity outcome builder with conflict termination, keeping the conflict version update, reason, identity and generated request ID specific to that caller. Delete supplies an empty identity and request ID. Missing executions use the activity display name.

## Paired fixture

Use the reusable `history-delete.yml` scenario `history_standalone_delete` with isolated PostgreSQL databases and pinned Go Frontend, Matching and Worker. The fixture checks exact NotFound status protos, including details, for missing current and explicit runs, a repeated delete after removal, post-delete Describe and a late completion. It deletes a closed predecessor while the successor remains started, deletes the current started successor by omitted run, then reuses the ID for a scheduled explicit-run delete. PostgreSQL checks cover the targeted execution, CHASM nodes and current pointer. The fixture does not cover standby replication, visibility indexing or inspection of the transient termination outcome before asynchronous deletion.

Actions `52226240899` at `643ae54ea` passed Go. Rust physically removed the predecessor and started successor, then returned the backing workflow storage message on late completion. Go returned `activity not found for ID: <id>`. The activity lease helper maps only missing execution errors for Describe and updates and preserves all other failures.

Actions `52227923524` at `baf7d90188dc99ca1e5766d04a6f87898bde6175` passed both one-iteration lanes, including explicit and omitted-run Describe after removal. The shared job verified the service executables, unique PIDs and scenario selection. The branch-only push caller was removed after verification.

## Operator integration

Operator branch `9303f9d57` moves update lease acquisition into `mutate_standalone<T>`. When combining, keep the activity_execution helper and Describe call, and acquire through `self.activity_execution(&shard, &key).await?` inside mutate_standalone for both operator and worker updates. Preserve ownership guards. Keep Delete after Describe and remove only its stub. Delete uses the generic CHASM delete transaction independently of operator updates.
