# History supplemental verification on M2

The last strict evidence here is run 52284402806 on 212820d07. Among
79 pinned HistoryService methods, 70 paired successes, two rejection-only
methods (CancelNexusOperation and InvokeStateMachineMethod) and seven
unobserved methods remain distinct. The seven CHASM routes are outside
this inventory. On a1f7b1eda7b3720af868e84385378f3fe60832d6 the only
existing runs were Matching 52350969764 and 52350949140. Strict coverage
at that SHA is unknown. Keep the prior strict result unchanged.

Use history-seven-supplemental.yml by workflow_call or manual dispatch
on one revision. It starts disposable Actions fixtures only. Do not mix
older artifacts into this run. Its evidence job downloads its own captures
and emits seven.json separately from HANDOFF, SYNC and PEERS.

| Methods | Measured window |
| --- | --- |
| ReplicateWorkflowState and ReapplyEvents | Reuse 6a907b79e producers and validator from run 52349686625. Four snapshot successes per side and three active reapply successes. Exclude successor calls. |
| ImportWorkflowExecution and ReplicateEventsV2 | Ordinary import only. Compare both second owners for each fixed first owner. Two calls on 7234 and four on 8234 after readiness. Retain passive transcript and storage checks from 492f08d5a and bc4a2085e. |
| CompleteNexusOperation and CompleteNexusOperationChasm | Reuse ca8515941 workflow-target windows, ordered calls and Go reloads. Three successful calls per owner for each method. |
| StreamWorkflowReplicationMessages | Reuse 04467fbd5 sender replay, delivery digests and durable checkpoint progression with a Go standby. This is a stream comparison, not a unary status. |

The join rejects altered revision, truncated Nexus trace and wrong passive
peer controls. Its source is an evaluation-only child of the pinned M2
base. A passing supplemental run cannot change strict totals or establish
all payloads, all stream receivers, or unrelated error-path parity.
