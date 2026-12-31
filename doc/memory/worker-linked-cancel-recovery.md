# Query cancellation attribution after Worker and coordinator replacement

[Focused Actions 52908867077](https://github.com/auenkr/temporal-rs/actions/runs/52908867077/job/163801233523) passed all four diagnostic cases at `1f71b5e968ea43408032e755d70cdce6c7f91bf9` above `46cc6fc01`. Select `linked=true` in worker-recovery.yml. The [strict Worker count gate](worker-batch-count-parity.md) still fails in every case. No production changes.

| System Worker replacement | Independent member closed during outage | Worker and public count | Attributed from history |
|---|---|---:|---:|
| Go to Rust | No | 10 | 11 |
| Rust to Go | No | 10 | 11 |
| Go to Rust | Yes | 9 | 10 |
| Rust to Go | Yes | 9 | 10 |

The batch retains its visibility query. Before submission the coordinator records eleven exact workflow/run pairs in a ledger workflow's start input. A disposable Go Frontend adapter attaches a public WorkflowEvent link to that ledger run on the batch's cancellation requests before normal validation. Go History persists links on the winning WorkflowExecutionCancelRequested event. The request ID itself is absent from public history. This is a prospective protocol and cannot recover earlier unlinked events.

After three closures, the fourth request is held before forwarding. The coordinator has signaled two credits and the heartbeat covers two successes. Both processes are killed. A new coordinator reads the ledger through public APIs, sees eight running targets and recognizes the third closure from the exact target history and ledger link. In the competing arms another caller cancels one of the eight with identical identity and reason and a distinct request ID before replacement. The ledger excludes that member and an independently canceled nonmember. Each closed run has exactly one request and one canceled close. Both system Workers resume at attempt two. The coordinator checks the final ledger separately from the workflow result and DescribeBatchOperation. No AdminService, SQL reads or gate files supply recovery credits in these modes.

## Trust boundary

The adapter reads the ledger run ID from a fixture file for stamping only. It rejects caller-supplied links in this experiment and recognizes the pinned batch protocol by deterministic request ID. This is not authentication. A caller copying the same ID could be stamped too. A real deployment would need trusted Worker provenance and reserved link enforcement, plus run-scoped ledger binding and protected credit writes. The tests cover different request IDs, a stable small manifest, one coordinator at a time and uninterrupted Go Frontend and History. They do not establish safety for arbitrary callers, concurrent credit writers or changing membership. The raw count must remain separate from this diagnostic until the runtime can enforce those conditions.
