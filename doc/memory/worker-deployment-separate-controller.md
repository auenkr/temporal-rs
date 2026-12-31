# Separate controller Worker for isolated rollback

[Focused Actions 53024564524](https://github.com/auenkr/temporal-rs/actions/runs/53024564524)
passed on d194c32f8ec1b4d895a351b87471e28d19ab4219. Dispatch deployment-provider.yml
with controller_lifecycle=live and public_delete=false. [Artifact 18354467619](https://github.com/auenkr/temporal-rs/actions/runs/53024564524/artifacts/18354467619)
contains the four histories, provider logs, Rust replay log and formatting
patch applied in 60974ba07.

## Contract and scope

[Source inspection 53023988455](https://github.com/auenkr/temporal-rs/actions/runs/53023988455)
used controller_lifecycle=contract at 0eee8a940. Go 6f1263af4e13f70502187053004d4680d582e043
pins auto-scaled-workers 782664acf475. Its wci/workercomponent/component.go
requests dedicated namespace placement, creates a namespace SDK client,
registers the instance and validation workflows plus activities, then returns
a client-close callback. Revision four permits deletion while compute is
disabled. Empty instances rearm idle timers without provider work.

The Rust server adds a separate namespace manager only when
TEMPORAL_WORKER_CONTROLLER_CLEANUP_EVAL matches all three batch, deployment
registration and deletion selectors in an evals-deployment UUID namespace.
The [runtime](../../rust/crates/temporal-worker/src/components/controller.rs)
owns its registry, polling client and sticky cache for one invocation on
eval-cleanup-controller. The normal manager handles cancellation and joining.
The [workflow](../../rust/crates/temporal-worker/src/deployment/workflow/cleanup.rs)
accepts only the two canonical empty rollback fixtures. It supports description
and deletion with timer cancellation. Shared polling remains disabled, the
deployment limit remains 100 and no default service selector changed.

## Comparison

The Go control runs the pinned instance workflow on a separate SDK Worker
managed by the test. Rust runs the controller inside the scoped server.
The [parent rollback driver](worker-deployment-controller-lifecycle.md)
submits cleanup twice per controller. Both activities completed on attempt
one with one accepted controller deletion and one successful update. Both
timers (start events 13 and 14) were canceled without a provider activity.

For the second controller, stop the Workers after querying the open run.
Observe cleanup scheduled while stopped, then restart. Go ownership changed
from go-cleanup-before to go-cleanup-after with system Worker 24165 to 24331.
Rust controller run 01a2cd94-6a5c-74c7-ab7d-800cca0d8dde changed from PID
24433 to 24585. Frontend, History and Matching stayed fixed. Both replayers
accepted all four histories. The existing negative parent and control namespace
checks also passed.

## Remaining provisioning dependencies

The driver supplies the rollback activity directly. This does not test a
failed compute create, a failed manager start, or live provider shutdown.
Full startup still needs the validation workflow, dynamic enablement,
version and interval getters, namespace WorkflowService client and provider
configuration. ValidateSpec and InvokeWorkersToRegisterTaskQueues must use
real provider contracts. Go skips already registered types, propagates
ResourceExhausted and otherwise falls back to invocation on describe errors.
Scaling, worker invocation, task-add signals and metrics pulls also need
provider implementations. Do not use the private simulated receipts as
evidence of provisioned capacity.
