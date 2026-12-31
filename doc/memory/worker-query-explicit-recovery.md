# Public query conversion across live Worker replacement

[Focused Actions 52881267071](https://github.com/auenkr/temporal-rs/actions/runs/52881267071)
passed on `6daf063fa00f4f391d19b35cc07f31b1cde97cbd` above `fcaf7bb14`.
Use `worker-recovery.yml` with `conversion=true` after registration. The
manual default retains the original [query experiment](worker-batch-coordinator-restart.md).
The temporary push trigger was removed after the run.

The [fixture](../../evals/worker/testdata/worker_recovery_test.go) pages
`ListWorkflowExecutions` two rows at a time for eleven running workflow IDs.
It verifies all exact pairs, persists the returned order in workflow input,
clears `VisibilityQuery` and fills `TargetExecutions` with workflow type,
business ID and run ID before submitting the batch. Conversion uses public
APIs without SQL or admin reads. A disposable Go Frontend overlay records
request IDs and holds calls starting at number four. It supplies no credits.

Both system Worker and coordinator are killed after three closures. The
explicit heartbeat has zero successes, page zero, estimate eleven and no
cursor. The new coordinator recovers the eleven pairs and checks eight still
running. The replacement Worker submits all eleven on activity attempt two.
The fixture verifies the three initial and eleven replay request IDs, exact
ordered public batch membership, workflow result, public batch counts and
one request and one canceled close per target. An excluded open run receives
no request and an independently canceled excluded run stays outside the batch.

| Replacement | Competing cancellation inside manifest | Worker successes | Public successes | Errors | Batch-caused closures in fixture |
| --- | --- | ---: | ---: | ---: | ---: |
| Go to Rust | No | 11 | 11 | 0 | 11 |
| Rust to Go | No | 11 | 11 | 0 | 11 |
| Go to Rust | Yes | 11 | 11 | 0 | 10 |
| Rust to Go | Yes | 11 | 11 | 0 | 10 |

In both competing cases the independent caller canceled `w00` with the same
identity and reason while both system Workers were down. The coordinator
waited for that exact run's canceled result before permitting replacement.
The earlier [run](https://github.com/auenkr/temporal-rs/actions/runs/52880236370)
passed both ordinary arms but hit namespace rate limits during an extra
visibility scan in the competing arms. Waiting on the run avoids that scan.

The controlled timing establishes ownership here. The eleven reported
successes alone cannot establish it. A retry on an already closed member can
succeed without causing its cancellation. The original [strict query gate](worker-batch-count-parity.md)
remains open. Freezing membership changes selection semantics and requires
bounded explicit payloads. This small stable listing does not prove snapshot
isolation, large-query handling, paused-run behavior or attribution for
arbitrary callers. Runtime and strict checks are unchanged.
