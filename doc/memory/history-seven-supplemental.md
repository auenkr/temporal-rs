# Supplemental History method checks on one revision

See the [separate M2 verification](history-seven-m2-supplement.md) for the later combined run.

`04467fbd5665f69ae740c43f29a7543a1bc8bb6a` on `wip/m6-seven` and `wip/m6-seven-chasm` is `d8558c228` with only the four evaluation and workflow files from `7dd7fc3ff` for native stream provenance. Go pin `6f1263af4e13f70502187053004d4680d582e043` and Rust sources are unchanged. Separate Nexus refs avoid Evals concurrency cancellation.

Keep [strict run 52182024993](history-combined-handoff.md) at 70 paired successes, two rejection-only and seven unobserved. Its input SHA differs. These fixtures supply independent behavioral evidence for the seven gaps. Do not pool them with the strict windows or infer success for `CancelNexusOperation` or `InvokeStateMachineMethod`.

## Replication and import

- `StreamWorkflowReplicationMessages` run `52182898960`, paired artifact `18005976782`, source artifacts Go `18005354175` and Rust `18006490558`. Both senders on 7234 used Go standby on 8234. The verifier checked process and socket identities, attempt and revision, replay equality and source/delivery digests for two events. Go task 1048582 and Rust task 1048581 each replayed across epochs 1 to 2. The checkpoint stayed at 1048576 until acknowledgment, then persisted at 2097152. This checks sender behavior with one receiver implementation. See audit `075a67020`.
- `ReplicateWorkflowState` run `52182908102`, paired job `161364347155` on 7234. Job logs and service manifest checks only, no uploaded artifact. Each side logged four OK, four Aborted, five Internal and one InvalidArgument. Snapshot replay retained next event 10. Stale rejection details were checked against each local transition history, Go 7/6 and Rust 6/5. This does not prove identical literal errors or absence of a physical rewrite.
- `ReapplyEvents` run `52182905125`, artifacts Go `18005222855` and Rust `18006415232`. On 7234 each original owner and each fresh Go successor returned one NotFound and three OK per phase. Phase zero signal counts were 0,0,1,1 with database versions 2,2,3,3. Phase one counts were 1,1,2,2 with versions 3,3,4,4. Warm duplicates were suppressed. Cold redelivery added one signal in both lanes. Neither this nor the state workflow independently binds a socket inode. See audit `3d8a0d26d`.
- `ImportWorkflowExecution` and `ReplicateEventsV2` shared run `52182902111`. All four owner combinations passed. Artifacts in first/second order were Go/Go `18005933115`, Go/Rust `18005866781`, Rust/Go `18006540993`, Rust/Rust `18005358442`. The import test exercises handler interruption, lost replies and takeover. Its final passive phase sends history batches directly to 8234 with gRPC retries disabled, waits for readiness on the first batch, then checks the current run, stored history and branch after repeated delivery. The second implementation selects the passive History owner.

Import logs identify the active History process and peer on 7234. Passive attribution on 8234 relies on launch configuration and successful checked calls. No standby interceptor or Go standby PID was captured. See per-row audit `0edf3887`.

## Nexus completion

| History method | Evals selector | Run | Artifact |
| --- | --- | --- | --- |
| CompleteNexusOperation | nexus_completion | 52182934115 | 18005863861 |
| CompleteNexusOperationChasm | nexus_chasm | 52182931106 | 18005278836 |

Both artifacts contain passing `baseline.json` and `rust_history.json` on the exact candidate with only History changed. Use those two lanes for comparison. Other service combinations in each artifact add no independent method credit. `evals/internal/scenarios/nexus_completion.go` prepares operations on Go, selects the configured History owner for direct 7234 calls, then reloads on Go. Each scenario checked success, failure and cancellation, duplicate NotFound and exactly one start and one terminal event with the expected identity and outcome. These are workflow-target fixtures. The service manifests and checked calls do not independently pin the listener inode across swaps.

All six workflow runs succeeded on attempt one. No strict checker changes, reruns or runtime changes. The seven methods have supplemental success evidence on this revision. The same-revision strict results below use only the three accepted producer windows.

## Strict comparison on the same revision

Unchanged `history-rpc-evidence.yml` run `52189118720` on `wip/m6-seven-check` passed with `discover=false`. Artifact `18008016384` records `04467fbd5665f69ae740c43f29a7543a1bc8bb6a` and the pinned Go revision above. Each input and the checker passed on attempt one. The comparisons used one iteration and Go peers with History swapped.

| Window | Ref under `wip/` | Scenario | Run | Artifact |
| --- | --- | --- | --- | --- |
| HANDOFF | m6-seven-handoff | history_handoff including legacy DLQ | 52186335171 | 18006663390 |
| PEERS | m6-seven-peers | all with history_trace | 52186338476 | 18006338130 |
| SYNC | m6-seven-sync | history_sync | 52186341955 | 18005719348 |

Across 79 distinct methods the checker counted **70 paired successes, two rejection-only and seven unobserved**. `methods.tsv` is identical to the earlier `52182024993` table. `CancelNexusOperation` and `InvokeStateMachineMethod` remain rejection-only. The six supplemental runs above cover exactly the seven absent names with six unary methods and one stream. They contribute zero rows to this strict calculation. Their evidence limitations remain unchanged even though the revision now matches.

The eight unmatched PEERS rows split into two Go-only and six Rust-only. Both affected methods also have paired successes. The exact messages remain in `evidence.json`.

- `DescribeWorkflowExecution` had two Frontend Unknown observations per side in `queue_executors`. The missing-execution template matches but generated workflow and run IDs differ. Workflow prefixes were Go `2355ad17`, `f3f3b41b` and Rust `862fd5be`, `b234346c`. No status remapping or ID normalization was applied.
- `RecordActivityTaskStarted` had four Rust-only Matching OK keys. Raw calls in `cancellation`, `child_workflow`, `visibility_list` and `workflow_activity` showed 1, 1, 3 and 1 Rust starts respectively, zero Go starts, and 1, 1, 3 and 1 successful completions on each side. This repeats the earlier eager versus ordinary dispatch pattern. The trace lacks per-activity event IDs to exclude duplicate state independently. The prior focused correlation on `552fe6837` remains separate.
