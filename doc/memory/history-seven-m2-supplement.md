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

## Verified supplemental result

[Run 52352616911](https://github.com/auenkr/temporal-rs/actions/runs/52352616911)
passed at `da22940b6e407286abea74a9b5e4006c4e7029c8`. All ten producers
and evidence job `161933895705` passed. The unrelated bootstrap comparison
was skipped. The verifier named all seven methods, reported four paired
snapshot successes and three active reapply successes, and rejected all
three altered inputs. The source Rust tree and Go pin match `a1f7b1eda`.

[Supplemental artifact 18074737844](https://github.com/auenkr/temporal-rs/actions/runs/52352616911/artifacts/18074737844)
has Actions digest `sha256:fdb6d6b6d88fc29ae67175a478557b095e6de2e057c63fd2e19fe5bb7785aac9`.

| Source | Artifact IDs |
| --- | --- |
| State, active reapply Go / Rust | 18075620603, 18073947381 / 18074353164 |
| Import first Go, second Go / Rust | 18074753365 / 18075661194 |
| Import first Rust, second Go / Rust | 18075331491 / 18075051868 |
| HSM and CHASM Nexus | 18073633678 |
| Stream sender Go / Rust | 18073284365 / 18075675892 |

Integrate `8575bea3c` and this evidence note. Omit the temporary
`da22940b6` push caller. No strict window was regenerated.
