# Listener-bound History Nexus completion comparisons

Branch `wip/m5-nexus-window` starts at `2c81a2736`. The prior replay suite `424443817` passed `52066220468` on another revision. This window reuses the existing workflow scenarios and adds live owner proof and ordered direct method, peer, status and message comparisons. The shared strict evidence checker is unchanged. Keep these two successes separate from HANDOFF, SYNC and PEERS totals until a same-revision aggregation includes them.

Actions `52173317635`, job `161333283271`, passed at `ca85159411800f81116030cd05e15cfb051796b1` against Go `6f1263af4e13f70502187053004d4680d582e043`. Artifact `history-nexus-window` ID `18000908122` contains `<scenario>/history-baseline/{go,rust}/target.json` and `calls.jsonl`. The initial run `52172385322` failed before completion because the workflow ID also forms an endpoint name. Use hyphens and independent stores to keep exact workflow IDs comparable without rewriting error messages.

| Scenario | Direct History RPC | Configuration | Per implementation |
| --- | --- | --- | --- |
| nexus_completion | CompleteNexusOperation | matrix.yaml, HSM token | 3 OK, 3 InvalidArgument, 9 NotFound |
| nexus_chasm | CompleteNexusOperationChasm | nexus-chasm.yaml, component reference | 3 OK, 3 Unimplemented, 9 NotFound |

Go creates real callback tokens on fresh PostgreSQL stores. Each selected History owner receives 15 calls with client retries disabled. The existing baseline proof checks all four process identities and the sole 7234 listener before and after the calls. Go Frontend, Matching and Worker stay fixed. Raw ordered JSONL must match across implementations. The three accepted operations cover early success, failure and cancellation. After reopening on Go, each history has one start and one terminal event with the expected outcome. Negative cases cover malformed HSM failure or absent CHASM outcome, missing and incorrect request IDs and duplicate completion. Unimplemented applies only to the absent CHASM outcome.

No production change was required. This checks workflow callbacks, not standalone root operations, Start, Cancel or HTTP transport.

## M2 reuse

The [integrated supplement](history-seven-m2-supplement.md) ran the same
scenario code and shell script at `da22940b6` in Actions run `52352616911`
(artifact `18073633678`). The integrated workflow uses `workflow_call` and
fails on missing artifact files. Keep each run tied to its measured revision
and exclude both from the strict inventory.
