# Scoped controller rollback and Worker lifetime

[Focused Actions 53022304060](https://github.com/auenkr/temporal-rs/actions/runs/53022304060)
passed at 30e4e6d42609ade174eaba74d95c2cba579ad062 against Go
6f1263af4e13f70502187053004d4680d582e043. Dispatch deployment-provider.yml
with controller_cleanup=true and public_delete=false, leaving other defaults.
[Artifact 18353154991](https://github.com/auenkr/temporal-rs/actions/runs/53022304060/artifacts/18353154991)
contains both provider logs and the runner formatting applied in e5e3f09dc.

## Wiring audit

Pinned Go service/worker/fx.go installs workerdeployment.Module and the
separate auto-scaled-workers/wci/workercomponent.Module. In
service/worker/workerdeployment/fx.go the deployment component registers
both workflows and both sets of activities per namespace. Parent and version
activities share a controller client. Register returns nil. The explicit
ClientProvider stop hook releases the reactivation signal deduplication cache.
That cache belongs to the deployment client and is independent of controller
deletion.

Go Activities.DeleteWorkerControllerInstanceFromDeployment rolls back a
controller when version startup fails. VersionActivities.DeleteWorkerControllerInstance
calls the same client during deletion. The Rust scoped server already bound
the latter and the controller status query. Parent rollback existed only in
the private provisioning fixture.

The [scoped registry](../../rust/crates/temporal-worker/src/components.rs)
now binds parent rollback under the existing matching registration and
deletion selectors. The [activity](../../rust/crates/temporal-worker/src/deployment/workflow/activities.rs)
requires the selected namespace, per-namespace activity queue, parent workflow
type and canonical parent ID for the parsed deployment. It reuses version
cleanup's History client, cancellation handling and missing-controller success.
The namespace registry owns the client reference through Worker shutdown.
No independent poller, background task or shutdown hook was added.

## Live evidence and limits

The [driver](../../evals/worker/testdata/deployment_provider_test.go) supplies
the parent workflow on a private queue and sends cleanup to the real system
activity queue. Pinned Go controllers run on a separate fixture queue with
test-invoke configuration. Each phase starts a distinct controller. Two cleanup
calls completed on attempt one with exactly one accepted controller deletion.

Go Worker PID 25082 restarted as 25232. Rust PID 25353 restarted as 25488.
The second phase observed a scheduled activity with the Worker stopped before
starting its replacement. Frontend, History and Matching PIDs stayed fixed.
Rust rejected a mismatched parent while leaving the controller queryable.
The control namespace had no Rust workflow or activity pollers.

This checks the rollback dependency in isolation. It does not trigger a full
failed compute create or stop during an outstanding RPC. The scoped parent
still rejects compute provisioning. Real controller update-with-start, scaling
updates and the separate controller Worker with provider dependencies remain
prerequisites. Keep private simulated providers out of startup. Shared polling
stays disabled and default capacity remains 100.
