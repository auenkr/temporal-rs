# Dedicated deployment deletion retries across Frontend loss

[Focused Actions 53018472742](https://github.com/auenkr/temporal-rs/actions/runs/53018472742)
passed at 74820cd8065011f7890f19649ade70e7685714c0 with Go pinned to
6f1263af4e13f70502187053004d4680d582e043. Select `legacy_switch=public-delete-fresh`
in deployment-provider.yml. Both runner formatting patches were empty.

| Initial → retry Frontend | Worker | Original update | Retry update |
| --- | --- | --- | --- |
| [Go → Rust](https://github.com/auenkr/temporal-rs/actions/runs/53018472742/artifacts/18351928653) | Go | 680238b2-584e-49fb-8b7b-f547bfe40b2b | aa862f57-71a3-4ef6-91f3-dc2d7546d379 |
| Go → Rust | Rust | 47bbdfe4-3467-427c-9355-29e4801085ed | d85c0728-db1b-45d3-930b-98f37a7f7de9 |
| [Rust → Go](https://github.com/auenkr/temporal-rs/actions/runs/53018472742/artifacts/18351494495) | Go | fb9d17cf-cf99-40ae-bc4b-6bbd8409fbf4 | fa4d8d93-331b-49db-ad36-1eeb7f167729 |
| Rust → Go | Rust | fbba4a50-ff60-4ea2-b68a-254d1415bac6 | 9ee065b4-abe5-4935-a0d3-1fa60c41be9c |

The [fixture](../../evals/worker/testdata/deployment_interrupt_test.go) uses
DeleteWorkerDeploymentVersion for both submissions. After the revision-one
parent accepts deletion of drained provider.current and its controller blocks,
crash the initial Frontend and cancel the outstanding client call. Keep Worker,
History and Matching PIDs fixed. Submit identical structured version and
operator arguments through the opposite Frontend. History is read only for
evidence. The retry needs no saved update ID or generic update call.

Before releasing the controller, both distinct updates must be accepted on
the same open parent run with neither completed. In each pairing the original
succeeded and the retry completed with application type
`Version not found in deployment` and message `version not found in deployment`.
Both Frontends mapped that outcome to a successful public response. The final
parent run scheduled one deletion activity. The earlier blocked capacity
attempt remains separately asserted. The version completed once and the
subsequent public repeat preserved its run ID and history length.

Current and ramping deletions returned FailedPrecondition before and after
the swap. Both queues retained routing. Go and Rust replayed all 32 closed
deployment histories. This covers loss while the operation is outstanding,
before completion. See [same-ID recovery](worker-deployment-legacy-delete-loss.md)
for reattaching through the generic API. Only isolated evals and their workflow
changed. Shared polling remains disabled and default capacity remains 100.
