# Queued namespace replication state changes

Base `46507ba180931eb0ca53e35ff89c8db7f542bad3` established [the History dependency and direct marker probes](worker-standby-markers.md). Pinned Go `6f1263af4e13f70502187053004d4680d582e043` service/worker/migration/activities.go describes the namespace at API priority, skips the update if the requested replication state already holds, and otherwise sends only the name and replication state to UpdateNamespace. The scoped Rust handler implements that sequence for NORMAL and HANDOVER. UpdateNamespaceState and ShardedUpdateNamespaceState each run on the corresponding dedicated queue and on default-worker-tq.

## Scope and identity

The target's Frontend blocks ordinary activity and workflow traffic during HANDOVER. The driver uses a separate private local control namespace. The SDK overlay directs the pinned Go Worker to that control namespace. The workflow driver disables eager activity dispatch and polls its own queue. Rust requires the existing scoped counts or lists binding, watermark group and wait cluster. Its global and watermark names identify the control namespace. Three additional settings enable state updates on the isolated global_active PostgreSQL active cluster only.

| Setting | Value |
| --- | --- |
| TEMPORAL_WORKER_MIGRATION_CONTROL_ID | Local control namespace UUID |
| TEMPORAL_WORKER_MIGRATION_STATE_NAMESPACE | Distinct global subject named evals-migration- followed by a canonical UUID |
| TEMPORAL_WORKER_MIGRATION_STATE_ID | Global subject UUID |

The control name has the same naming constraint. Both IDs must be nonzero, distinct and canonical. The runtime checks the control ID. Each state dispatch verifies both registered names and IDs, local versus global status, active cluster and configured remote membership. The update response must still identify the requested subject and state. WaitHandover in this group checks the same subject before waiting and again on success. Groups without the state setting retain their original namespace guard. WaitReplication and WaitCatchup keep their original scopes.

Frontend UpdateNamespace has no expected namespace ID or conditional version field. The response check detects mismatches but cannot reverse an intervening rename or replacement. Keep the fixture exclusive and disposable. Do not concurrently recycle names. The pinned Go activity has no equivalent extra ID precondition. Its input and scope are controlled by the synthetic driver.

## Evidence

The initial build at `00ad665e6` stopped before live execution because the shared JSON decoder requires Default. [Actions 53167641615](https://github.com/auenkr/temporal-rs/actions/runs/53167641615) passed on `fa9cc411e65227bacac48327fae09dc4cd597ce4` after the derive was added. [Artifact 18413433464](https://github.com/auenkr/temporal-rs/actions/runs/53167641615/artifacts/18413433464) records five focused tests passing, one direct-only probe ignored and two queued handoffs passing. The Rust sender also rejected a different subject with non-retryable InvalidArgument. The unit test prohibits writes for stale control or subject IDs and repeated NORMAL.

Both Rust History processes use the separate `46aa3849a4d20e659e1642274e05aa2491f9ac00` build. No History ancestry is needed. The driver stops standby before starting a shard-one subject execution, queues HANDOVER twice and waits for a heartbeat and all four real markers. The sender exits before the successor starts. The primary and companion waits must heartbeat on attempt two with a prior heartbeat timeout. Canceling the companion leaves the subject in HANDOVER. On success the driver releases cleanup only after all durable reader positions pass their markers and every live acknowledgement covers its marker. The workflow uses a disconnected context for two NORMAL requests. Both local histories must equal the original two-event history, and all markers must disappear. The active cluster stays fixed.

## Primary cancellation and final comparison

[Actions 53169564172](https://github.com/auenkr/temporal-rs/actions/runs/53169564172) passed at `76c81b73161def732537fa9890757a1f9b3e0e86`. [Artifact 18414520932](https://github.com/auenkr/temporal-rs/actions/runs/53169564172/artifacts/18414520932) includes live.log, unit.log, the runner formatting patch applied here and History binary SHA-256 `4e68a70241d0d0acd066553b616a6bdd644756189b8807adebc692b30eb93cf7`. The manual workflow was restored at `bd99c0621`. To reproduce, use the isolated worker-global-live job at the tested revision with EVALS_QUEUE_STATE=1, EVALS_WAIT_MARKERS=1 and EVALS_WAIT_RUST_HISTORY=both.

| Sender → successor | State and primary wait | Outcome |
| --- | --- | --- |
| Rust → Go | Classic | Four durable ACKs, successful wait, NORMAL |
| Go → Rust | Sharded | Four durable ACKs, successful wait, NORMAL |
| Rust → Go | Sharded | Primary canceled, NORMAL before reconnect |
| Go → Rust | Classic | Primary canceled, NORMAL before reconnect |

All four companion waits canceled on attempt two. Both canceled primary workflows produced one canceled wait and four completed state activities each. Marker removal preceded standby restart in both cancellation cases. The persisted shard-one cursor then advanced beyond the held task. All four cases preserved equal local histories and unchanged active-cluster ownership.

The state changes and waits used real queues. The synthetic driver uses the dedicated route for entry and the default route for restoration, with the second request on the other route testing idempotence. Stale ID rejection and no-write checks are direct unit coverage. The wait activities recovered after heartbeat timeout. No state update response was lost in flight. This does not demonstrate a complete stock migration workflow, active-cluster switching, or a conditional namespace update. UpdateActiveCluster remains the next scoped mutation gap.
