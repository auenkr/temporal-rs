# Live Worker waits with Rust standby and real handover markers

This extends [three-cluster recovery](worker-handover-catchup.md) from `02253eacbd22d1f03696e82c9c2352e56ecc8915`. Go remains pinned to `6f1263af4e13f70502187053004d4680d582e043`. No History sources or commits were added to the Worker branch.

## Reproduction and dependency

[Baseline Actions 53161382648](https://github.com/auenkr/temporal-rs/actions/runs/53161382648) tested `096f8f01ba9858cda3667ce1d5ac84a38e2fae3d` with the pre-fix History from the Worker checkout. Both jobs completed both directions of Worker replacement and the replicated history checks. [Go active and Rust standby](https://github.com/auenkr/temporal-rs/actions/runs/53161382648/artifacts/18410368980) passed the marker phase too. [Rust active and Rust standby](https://github.com/auenkr/temporal-rs/actions/runs/53161382648/artifacts/18411087980) failed the publication assertion. Shard 1 still returned nil for the namespace marker with standby ACK 1049043 after a successful Frontend update to HANDOVER.

The focused reproducer is verifyWaitMarkers in evals/worker/testdata/migration_wait_progress_test.go. Stop standby, start a new shard-one execution in a synthetic global namespace, retain its source history, set replication state to HANDOVER through the active Frontend and read GetReplicationStatus filtered to standby. Require one resolved marker per active shard keyed by namespace name. The failure occurred before a wait handler saw the marker. A missing marker must keep the wait pending.

The History owner's [Actions 53161392086](https://github.com/auenkr/temporal-rs/actions/runs/53161392086) tested `b1224059db977abc2662bdb1a045edf6e6660067`. Its final commit `46aa3849a4d20e659e1642274e05aa2491f9ac00` has the same Rust tree. The History queue service must forward namespace registry replay and updates to the shard handover tracker. The pre-fix callback only rescheduled tasks. Keep the History revision as an explicit dependency when integrating these evals.

## Scope of the evidence

The standby and both placements use separate disposable Actions databases. The reference replica stays Go. Full Worker servers handle real SDK activities on private queues, with each sender killed and reaped before the successor starts. WaitReplication and WaitCatchup must complete on attempt two after real progress. Missing-marker WaitHandover calls must heartbeat again on attempt two and cancel cleanly. One single-attempt catch-up control per wave must time out. Native replication must produce identical local histories with redirection off and a durable next unread position beyond the selected task.

The positive handover phase stops the Worker and workflow driver first. Go Frontend fences normal workflow and activity RPCs in the handing-over namespace. No exemption was added. The scoped Rust registry dispatches directly against live History and must emit an empty heartbeat while shard one lags. The driver restarts Rust standby only after this observation. All four ACKs must cover their original markers and each persisted replication reader must be strictly past its marker. The pinned Go SDK test environment dispatches the matching methods after coverage. Go queue names label the comparison, without Matching delivery in this phase. Both implementations check classic and sharded methods for default and dedicated routes. The driver returns the namespace to NORMAL, checks marker removal and compares the retained history on both clusters. The active cluster never changes.

## Pinned verification

[Actions 53163591437](https://github.com/auenkr/temporal-rs/actions/runs/53163591437) passed on Worker `8f5e14f9f79569dc9732859b4bd8b34c957f9988`. To reproduce, use the worker-global-live configuration at that revision. The temporary trigger was restored at `991f85d29`. A separate checkout built temporal-server from `46aa3849a4d20e659e1642274e05aa2491f9ac00` without worker-batch. Each comparison checked its revision and executable SHA-256 `4e68a70241d0d0acd066553b616a6bdd644756189b8807adebc692b30eb93cf7`, then verified each Rust History PID against that binary. The Worker binary came from the Worker checkout with worker-batch enabled. Both formatting patches were empty.

| Active and standby History | Marker IDs in shard order 1–4 | Result |
| --- | --- | --- |
| [Go and Rust](https://github.com/auenkr/temporal-rs/actions/runs/53163591437/artifacts/18412675119) | 1049215, 1049094, 1049548, 1048837 | All ACKs equal, all durable cursors strictly past |
| [Rust and Rust](https://github.com/auenkr/temporal-rs/actions/runs/53163591437/artifacts/18411752123) | 1049302, 1048989, 1048951, 1048824 | All ACKs equal, all durable cursors strictly past |

Across both jobs, 32 replication and catch-up waits recovered, 16 pending handover activities canceled on retry and four single-attempt controls timed out. All 16 direct marker checks passed. Both jobs verified marker removal and local history parity after returning to NORMAL. The newer History build resolved the earlier publication blocker. The next scoped handover registration is UpdateNamespaceState, followed by UpdateActiveCluster. The eval uses Frontend directly for the state transition and does not register either mutation.
