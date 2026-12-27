# Recovering an absent standalone activity on verification

Branch `wip/m5-missing-initial` starts at 8c9254f30. Dispatch namespace-smoke.yml with `global_restore=true` and `history_case=activity_failback_missing_initial`. Only the receiving History varies. The promoted sender and other peers use Go 6f1263af4e13f70502187053004d4680d582e043.

Baseline 82e3a0877 run 52115829000 withheld transition 1 before SendMsg. Go job 161149112681 requested a snapshot with no base. Rust job 161149112366 repeatedly received verification task 1048630 and stopped before acknowledgement with workflow execution not found. The receiver never requested state. Go executable_verify_versioned_transition_task.go maps missing mutable state to SyncState with nil transition and version histories.

Rust now treats a persistence NotFound for a concrete activity run as an absent sync base. Other errors propagate. Existing namespace, source, owner, current run, tree validation and post-apply transition coverage checks still apply. The RPC runs without a run lease. The first pair passed at ffee8c1fb in 52116052613.

Final code 017a86ae60f1ba4b9c788ce7d03fe2e9dd80b39e passed run 52117333563. The relay checked the committed source and absence of receiver CHASM and execution rows, then observed a verification instead of retransmission. Each receiver made one SyncWorkflowState request to target 1 with nil base and received a full snapshot for the same run, with is_first_sync false. The relay blocked the covering acknowledgement before killing History.

| Receiver | Job | Task | Blocked exclusive watermark | History PIDs | Initial, verification, duplicate streams |
| --- | --- | --- | --- | --- | --- |
| Go | 161153896585 | 1048633 | 1048634 | 6462 to 7158 | 2, 5, 8 |
| Rust | 161153896383 | 1048614 | 1048615 | 6816 to 7554 | 3, 5, 8 |

Both databases matched the original nodes' data and last-update transitions. Ordered receiver rows and db_record_version survived the crash. The exact verification replay left both databases unchanged and required no second sync. After 513 same-stream pressure starts, both clusters agreed on three heartbeats and the completion payload across failback. The existing activity_failback_receiver_crash mutation case passed at the same SHA in 52117337058, Go 161153908625 and Rust 161153908255.

Scope is an eventless eager first attempt with a live owner and intact PostgreSQL. Missing terminal-only runs, divergent histories, successor runs and loss of the source database remain untested. No deadline or application retry changes.
