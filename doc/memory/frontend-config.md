# Frontend configuration coverage

## New-controller validation and internal History transport

`frontend_config` passed on fresh pairs in Actions `52001160728` (`979324c783d0c27b20bc92a971025a08aab6821a`) and `52001979576` (`ec7a076ba64313c7c2ddb97bbaf01f92f959b47a`). Both runs required two independent successful proposed-controller validations before creating the deployment version, then one existing-controller validation per Frontend, with exactly three OK traces. The existing compute mutation/readback, all other configuration checks, formatting and five Rust deployment tests also passed. Only Frontend changed; History, Matching and Worker remained pinned Go.

**Default Go limitation:** run `52000287410` returned InvalidArgument/context deadline exceeded after about 35 seconds even though the Go worker finished ValidateSpec and the temporary validation workflow closed successfully at event 15 in about 24 ms. Pinned `go.temporal.io/auto-scaled-workers` `v0.0.0-20261113173819-782664acf475`, `wci/client/workflow_interaction.go:95`, polls only `resp.GetHistory().GetEvents()`. Go History defaults to returning events inside `response.history` instead. Setting `history.sendRawHistoryBetweenInternalServices=true` puts the batch in the outer `history` field, as in `go/tests/testcore/dynamic_config_overrides.go`. Leave `frontend.sendRawWorkflowHistory` false. No production defaults were changed.

With that setting, run `52000371973` passed Go but timed out on Rust despite a completed workflow. Rust's controller poll now takes the final event from the outer batch or falls back to nested history. The fixture helper emits the required internal transport flag alongside `workercontroller.enabled=true` and `workercontroller.compute_providers.enabled=[test-invoke]`; use its complete output with the provider protobuf and the pinned Go per-namespace worker. This is not acceptance of the default Go configuration or of a real cloud provider.

## Original existing-controller comparison

`Frontend configuration parity` run `51999310803` passed at `37fda3a8a575115b930b9e11a272c29bf5871964` on `t3/codex-frontend-config`. `EVALS_SCENARIO=frontend_config` runs once per fresh PostgreSQL pair at `127.0.0.1:7233`, changing only `FRONTEND_IMPL=go` to `rust`. History, Matching and Worker stay Go. The workflow checks listener ownership, 17 required OK methods, eval results, stable observations including error codes/messages, and formatting. No Rust production discrepancy was demonstrated.

## Successful calls

- CreateSchedule, UpdateSchedule, DescribeSchedule, ListSchedules, CountSchedules, DeleteSchedule: paused schedule, changed notes and one matching ID/count after visibility caught up.
- ListTaskQueuePartitions, UpdateTaskQueueConfig, ResetStickyTaskQueue: one workflow and activity partition each, activity rate 17 plus reason and identity, reset on a running execution (not a populated sticky cache).
- CreateWorkerDeployment, SetWorkerDeploymentManager, CreateWorkerDeploymentVersion, UpdateWorkerDeploymentVersionMetadata, ValidateWorkerDeploymentVersionComputeConfig, UpdateWorkerDeploymentVersionComputeConfig, DeleteWorkerDeploymentVersion, DeleteWorkerDeployment: manager and payload readback, side-effect-free validation, full compute config equality after changing task queue type, then cleanup.
- GetWorkerBuildIdCompatibility and UpdateWorkerBuildIdCompatibility already have enabled read/write coverage under `frontend_reporting` (run `51993721019`); its default namespace also checks disabled reads. Do not classify these as unsupported.

## Negative and disabled calls

Both sides returned InvalidArgument for missing worker config, queue, execution, manager identity, deployment name, metadata entries, compute groups, build ID, schedule workflow type and a workflow-queue rate limit. A supplied worker config instead returned Unimplemented, as did FetchWorkerConfig. Pinned Go does not implement either command's success path. Separately, DescribeDeployment, GetCurrentDeployment, GetDeploymentReachability, ListDeployments and SetCurrentDeployment always return Go's deprecated deployment Unimplemented message. These seven are rejection parity, not live successes.

## Fixture details

From `go/`, run `go run ../evals/testdata/frontend-config/main.go` on Actions with `CONFIG_PROVIDER` pointing at a temporary protobuf file. Append stdout to a copy of `evals/config/frontend-reporting.yaml` and use that copy for `DYNAMIC_CONFIG`. The helper uses the pinned server module's test-invoke fixture, not a real compute provider. The version starts with a workflow group and no-sync scaler. Set `update_mask.paths` to `task_queue_types` for the activity change: without it the Go baseline acknowledged the update but retained workflow routing (`51998643522`). The separate no-controller validation workflow timed out polling on Go (`51998021131`); only existing-controller success is established here. The earlier non-compute comparison passed in `51997344643`.
