# Server-recorded cancellation origins across Worker replacement

The existing public histories can prove which workflow initiated a winning external cancellation in this same-namespace fixture. Direct batch cancellation lacks the required server-side source binding. No retrospective receipt can be inferred from a successful retry. Keep the [strict count gate](worker-batch-count-parity.md) unchanged.

## Live comparison

[Focused run 52910953552](https://github.com/auenkr/temporal-rs/actions/runs/52910953552/job/163808014079) passed at `4feccbac118afbf9192d1411c40f329a46ca707f` above `75414bc47`. Dispatch `worker-recovery.yml` with `receipt_probe=true`. In each case the coordinator and system Worker died after three query targets closed with two checkpointed successes. A new coordinator read both public histories before starting the replacement system Worker. Go Frontend and History stayed up.

| Worker swap | Independent member | Worker count | Diagnostic ledger | Direct origins / events |
|---|---|---:|---:|---:|
| Go to Rust | No | 10 | 11 | 0/12 |
| Rust to Go | No | 10 | 11 | 0/12 |
| Go to Rust | Yes | 9 | 10 | 0/12 |
| Rust to Go | Yes | 9 | 10 | 0/12 |

Each row covers eleven members and an excluded control. The [adapter links](worker-linked-cancel-recovery.md) still depend on deterministic request IDs. None supplied a trusted source. All four strict comparisons remained false. After restart a linked cancellation against the independently closed control returned success in every case. Each control still had one original cancellation request, one canceled close and zero link credits.

A separate workflow outside the query requested cancellation of an exact target run via the SDK. All four winning target events carried the source workflow ID, run ID and initiating event ID 5. Looking up that event in the named source run found a RequestCancelExternalWorkflowExecutionInitiated event naming the same target workflow and run. This positive control demonstrates a durable server-generated relationship. It does not establish that the source was an authorized batch or that the batch Workers used this path.

## Feasibility without a public API change

Go's transfer executor in `go/service/history/transfer_queue_active_task_executor.go` and Rust's `rust/crates/temporal-history/src/engine/external.rs` supply the source run and initiating event from a durable workflow command. Go's public cancellation handler forwards namespace and cancellation request without that origin. Both batch Workers call the direct API from an activity. There is no corresponding external initiation event in the batch workflow. The [principal probe](worker-cancellation-principal.md) also found no authenticated batch assignment.

Go's `service/history/api/requestcancelworkflow/api.go` and Rust's `engine/signal.rs` skip writes for already closed or already requested executions. A receipt must be committed with the first accepted target event and survive retries and replication. A separate write after RPC completion can lose credits on crash or falsely claim a prior winner. The internal cancellation request ID alone omits the trusted source run and is absent from public history.

One prospective design uses real external cancellation commands from a verified batch workflow. Check the authoritative job run, namespace, exact manifest member, winning target event and reciprocal source event before counting once. This requires new workflow behavior, compatible replay/versioning across Go and Rust, and bounds on history growth and retention. Existing activity-based jobs lack these commands. Keeping that architecture instead requires a trusted internal assignment from the batch run to the acting Worker, atomic server-owned receipt storage and a protected recovery reader. Do not fabricate external event references or accept caller-provided links as proof. Neither design is implemented here. Rust History was inspected in source only.
