# Validation on the isolated deployment controller Worker

[Actions 53026359754](https://github.com/auenkr/temporal-rs/actions/runs/53026359754)
passed at 2da02afefbb7af234980807ab6420ebcb117c9fe with Go
6f1263af4e13f70502187053004d4680d582e043 and auto-scaled-workers 782664acf475.
Dispatch deployment-provider.yml with controller_lifecycle=validation and
public_delete=false. [Artifact 18356110107](https://github.com/auenkr/temporal-rs/actions/runs/53026359754/artifacts/18356110107)
includes both normalized outcomes, 28 closed histories, replay logs and the
runner formatting applied in 0349d05e5.

The [controller registry](../../rust/crates/temporal-worker/src/components/controller.rs)
binds the [validation workflow and activity](../../rust/crates/temporal-worker/src/deployment/workflow/validation.rs)
only on the isolated cleanup queue. It reads the namespace workflow revision,
enablement and allowed provider list. The workflow records validateWorkflowVersion
and workerControllerEnabled through mutable side effects. ValidateSpec runs
with a 15 second start-to-close timeout and one attempt. Its InvalidArgument
failure is unwrapped at the workflow boundary.

The [Go control](../../evals/worker/testdata/deployment_validation_test.go)
calls pinned ValidateSpecWorkflow and Activities.ValidateSpec with the local
test-invoke provider. Before restart, disabled validation returned nonretryable
FailedPrecondition without scheduling an activity. After restart, only the
disposable namespace enabled validation and test-invoke. Both implementations
matched on every message, application type, nonretryable flag and activity count.

- Missing groups, an empty map, an update mask, undefined and duplicate task
  types, unknown provider and unknown algorithm failed before an activity.
- Region selection without a configured region, unavailable test-worker-set
  and illegal_field in JSON failed in one validation activity each.
- Valid test-invoke JSON succeeded in one activity. No worker invocation,
  resource creation, resize or external provider call was made.

Both replayers accepted 12 validation histories per owner with the opposite
enablement getter and all four [cleanup histories](worker-deployment-separate-controller.md).
The default limit remains 100. Shared polling and production activation stay off.

## Remaining provider work

The scoped validator implements only local test-invoke JSON semantics with
no scaling algorithm. Multi-region coverage, full provider payload decoding,
algorithm validation and launch-strategy compatibility require separate
coverage. Real providers need their own configuration and namespace allowlists,
region handling and client lifetimes. Registration, worker invocation,
scaling, task-add handling and metrics pulls remain unbound. Successful
validation here establishes no provisioned capacity.
