# Public legacy deletion across an in-flight Frontend loss

[Focused Actions 53014890463](https://github.com/auenkr/temporal-rs/actions/runs/53014890463)
passed at 2a083624d041e0c69b3a86e848bb216e45e277b8. Select
`legacy_switch=public-delete-loss` in deployment-provider.yml. Pinned Go was
6f1263af4e13f70502187053004d4680d582e043. Artifact directories identify
the Worker and the initial Frontend. Both runner formatting patches were empty.

| Initial → retry Frontend | Worker | Accepted parent update ID |
| --- | --- | --- |
| [Go → Rust](https://github.com/auenkr/temporal-rs/actions/runs/53014890463/artifacts/18350857425) | Go | 2f664b19-3fb3-417d-b2e7-9ab3badb98b9 |
| Go → Rust | Rust | c1359319-fd2a-4976-9c5c-bdfc494b16bc |
| [Rust → Go](https://github.com/auenkr/temporal-rs/actions/runs/53014890463/artifacts/18352225411) | Go | 8e4d15bb-099d-4205-b856-ad6f1e0a3688 |
| Rust → Go | Rust | cc6e8833-c4b1-47fe-a907-6a2dd4d6faa8 |

The dedicated DeleteWorkerDeploymentVersion RPC generates a fresh update ID
on each submission. Identity alone cannot select the original ID. The
[fixture](../../evals/worker/testdata/deployment_interrupt_test.go) reads the
accepted request from the revision-one parent's public history and resubmits
that exact request and run via WorkflowService.UpdateWorkflowExecution.
This requires access to the parent history and update APIs. Clients limited
to the dedicated delete RPC cannot explicitly reattach by ID.

After [natural drainage and takeover](worker-deployment-legacy-public-delete.md),
the disposable controller holds its accepted delete update. The original
public call is outstanding and the parent has accepted deletion without
completing it. Crash only the Frontend and cancel the waiting client to stop
automatic retries. Verify the opposite executable and unchanged Worker,
History and Matching PIDs. Before releasing the controller, require the
same update ID and parent run at Accepted with no outcome. Poll that reference
through completion after release.

All four histories of the final parent deletion contained one acceptance,
one linked success and one delete activity. The earlier blocked capacity
attempt is checked separately. Version activities stayed on attempt one,
forgot both queues and completed on revision one. Both Frontends protected
current and ramping versions. A subsequent dedicated delete succeeded with
unchanged closed run ID, history length, parent state and Matching routing.
Both replayers accepted all 32 deployment histories. The loss occurred before
completion, so this does not simulate dropping an already serialized reply.
Only isolated evals and the focused workflow changed. Capacity remains 100
by default and shared polling remains disabled.
