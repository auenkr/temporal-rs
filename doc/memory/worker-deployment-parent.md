# Parent deployment workflow and registration dependencies

The inventory in 0e24c1c17 counts registrations in Components. The deployment
parent and version implementations already exist in temporal-worker. Their
isolated example is not a complete service binding. Keep the per-namespace
poller unchanged until all the following dependencies are available.

| Binding | Required inputs and responsibilities |
| --- | --- |
| components.rs and services/worker.rs | Pass the namespace ID and name from the same Namespace, supply the clients below through Dependencies and gate both workflow names and their activities as a unit. Components currently has History and Frontend but lacks a Matching service and namespace SDK client. |
| deployment/workflow.rs register_with_drainage | Register the version before the parent as in Go workerdeployment/fx.go. Supply namespace-scoped revision, demotion, grace and refresh settings. Wire the max version limit in place of the current fixed 100. Replay must follow recorded values. |
| workflow/creation.rs register_start | Supply History, namespace ID and max ID length. This also registers RegisterWorkerInVersion, SyncWorkerDeploymentVersion, DeleteWorkerDeploymentVersion and DeleteWorkerControllerInstance through activities.rs. Preserve request IDs on retries. |
| workflow/propagation.rs register_matching | Supply Matching and namespace ID for both user-data writes and propagation checks, including unversioned ramp. |
| sdk.rs register_lifecycle | Supply a namespace-bound SDK client, Matching and namespace ID for drainage visibility, poller checks and controller status. The isolated example uses the sdk feature. |
| Remaining work | Legacy parent start needs StartWorkerDeploymentWorkflow. Verify eviction, missing queue checks, controller provisioning and rollback, legacy routing and activity failure handling before enabling shared polling. |

Review examples/scheduler.rs for the assembly order. Its isolated queue adapters
and fixed endpoints must stay out of the service. See worker-deployment-version-start.md
for the private version registry and revision 0 and 1 startup evidence.

## Paired comparison

Branch `wip/m6-deployment-parent` extends e02d7723e through
`fd6693fc0868b8fd4e10979f5ea24b6038d5008f`. Actions 52270627900 job
161646455205 artifact 18039768802 passed with Go server
6f1263af4e13f70502187053004d4680d582e043. Five parent histories covered
12 tasks and 49 commands. The same run checked five version histories,
12 tasks and 66 commands. All 41 runtime tests, formatting and focused
Clippy passed.

Go defaultActivityOptions serializes the zero maximum retry interval as
a present empty duration. Rust previously set it only for legacy parent
startup. The shared creation::activity_options now supplies the same
field for StartWorkerDeploymentVersionWorkflow and legacy parent start.
The parent fixture checks ordered commands, update event group markers,
user metadata, retries, memo and continuation state. A successful create
starts one version. A repeated request with the same ID starts none.
Non-retryable start failure leaves no version. A summary signal retains
the parent request ID. A force signal continues without creating a version.

Run 52268710163 showed that identical update acceptance messages can encode
the payload metadata map in opposite orders. Compare decoded protobuf
acceptance and response values, IDs, sequencing and type URLs. Failed
responses compare update ID, message, failure info and cause. As in the
version fixture, only older TemporalChangeVersion entries are sorted.
The new collection is compared with duplicates retained and newest first.
Run 52269563006 passed before the final group and metadata checks.

These are synthetic WorkflowService tasks and mock activity results only.
The tests never invoke a deployment service, start a real deployment or
enable a per-namespace component.
