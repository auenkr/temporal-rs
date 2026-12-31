# Public deletion of an already-drained revision-one version

[Focused Actions 53011180600](https://github.com/auenkr/temporal-rs/actions/runs/53011180600)
passed on e263840bda8486ecfbe32b3a226fe268b3877b6f. Select
`legacy_switch=public-drained-delete` in deployment-provider.yml with other
defaults. [Go Frontend evidence](https://github.com/auenkr/temporal-rs/actions/runs/53011180600/artifacts/18349452448)
and [Rust Frontend evidence](https://github.com/auenkr/temporal-rs/actions/runs/53011180600/artifacts/18349763852)
each cover both Go and Rust replacement Workers. Directory names give Worker
first and deletion Frontend second. Both runner formatting patches were empty.

Go 6f1263af4e13f70502187053004d4680d582e043 seeds each disposable Actions
database through the [two natural drainage checks](worker-deployment-legacy-direct-delete.md).
Wait until the open parent and version both carry Drained in revision-one
start inputs. Replace the Worker and, for the Rust Frontend case, replace
only the Frontend next. The fixture verifies the executable and unchanged
Worker, History and Matching PIDs across that Frontend change. History and
Matching stay on Go. The test namespace uses capacity three.

All four combinations passed the following public WorkflowService checks
using DeleteWorkerDeploymentVersion with structured deployment versions.

- Both provider.next (current) and provider.build (25% ramp) returned typed
  FailedPrecondition with the same current-or-ramping message. Their runs
  stayed open and the parent snapshot stayed equal.
- Deletion of provider.current completed in the original revision-one runs.
  The operator identity replaced routing-operator. The replacement Worker
  checked pollers, called controller deletion, forgot both queue entries and
  checked propagation. The parent continued to revision two retaining both
  active routes. Matching agreed on both queues.
- Repeating the successful request preserved the closed version run ID and
  history length, parent state and Matching membership. This covers a retry
  after completion. No in-flight response loss was injected.
- Both replayers accepted eight closed histories per pairing, 32 total.

No production changes were needed. Default capacity remains 100 and shared
deployment polling stays disabled. The fixture excludes drainage overrides,
legacy string requests and live compute controllers.
