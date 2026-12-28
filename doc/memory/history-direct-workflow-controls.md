# Workflow controls inside the HANDOFF listener window

Base `2c81a2736`, probe and Rust delta `dffa40670`, branch-only workflow `e4dfd64ba`. Actions `52170322459`, job `161323699098`, artifact `evals` `18000054957` passed on `e4dfd64ba35e5f08b31ce064af63ac7cbbee9912`. In `history-baseline/inventory.tsv` each of the four methods was `override` and `success+exact-error`. The default inventory saw 53 direct methods; the separate legacy DLQ inventory saw 16, not these four. Do not sum inventories or combine these figures with another SHA. The single-revision HANDOFF/SYNC/PEERS checker is unchanged and needs fresh integrated evidence.

Ported from `20183a044` (run `52119143684`). The probes inherit `historyConn(ctx)` inside the existing before/after listener proof on 127.0.0.1:7234. No scenario-local swap or stdout encoder. Public clients supply setup and independent readback, not direct credit. The original dedicated scenarios remain the evidence for swaps during these operations.

- PauseWorkflowExecution and UnpauseWorkflowExecution: explicit and current runs, replay and conflicts, exact too-long reason and failed-precondition statuses. Both peers ended at ten events with task 10 scheduled and no pause metadata.
- ResetWorkflowExecution: three fresh forks from the original at event 4, including reuse of the first request after a different request. Verified ancestry, terminated predecessors, current execution, fork failure linkage, final completion and stable SQL across invalid boundaries and retries.
- RespondWorkflowTaskFailed: worker failure, transient retry and replay, exact history and persisted attempt 3. Malformed bytes return InvalidArgument `error deserializing task token` (restored the tested Rust decode error only); stale and consumed tokens return NotFound `Workflow task not found.`

## Integrated evidence

The integrated revision 212820d07 already included the same three control files, the default listener hook and the malformed-token response. [HANDOFF 52278175523](https://github.com/auenkr/temporal-rs/actions/runs/52278175523) passed there. See [the inventory for that revision](history-seven-routes-212820d07.md#strict-historyservice-inventory) for the same-revision join. These observations do not measure later branch tips.
