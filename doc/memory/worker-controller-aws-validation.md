# Scoped controller AWS configuration validation

[Focused Actions 53028127813](https://github.com/auenkr/temporal-rs/actions/runs/53028127813)
passed on 5d67ea1760ed967ca51b26be671b95c8113a5447 from a1c436faf.
Use deployment-provider.yml with controller_lifecycle=validation and
public_delete=false. [Artifact 18356003346](https://github.com/auenkr/temporal-rs/actions/runs/53028127813/artifacts/18356003346)
contains go-revision, both validation.txt files, controller-replay.log,
closed histories and the runner formatting patch applied after the run.
The control uses Go 6f1263af4e13f70502187053004d4680d582e043 and
auto-scaled-workers 782664acf475.

The [previous validation scope](worker-controller-validation.md) now selects
aws-ecs and aws-lambda alongside test-invoke only when allowed by namespace
configuration. The isolated fixture enables these after restart. The activity
reads the global role and external ID requirement (default true). Shared
polling remains disabled and capacity remains 100.

Both Workers matched on 24 cases each. Eight ECS and four Lambda failures
each scheduled one ValidateSpec activity and returned InvalidArgument with
identical text and retryability. The fixtures exercise non-string roles,
missing role_external_id, ECS cluster, service and region checks, regionless
ARNs, incorrect IAM service or resource and missing Lambda function ARN.
Rust replayed all 48 validation histories and four before/after controller
histories. The existing valid test-invoke case still passed.

Keep Go fixtures invalid before buildAWSConfig or newLambdaClientFn.
All values are synthetic. No infrastructure or production access was used.
Rust unit coverage checks the role requirement on and off and rejects locally
valid settings with nonretryable FailedPrecondition at the activity boundary.
Live credential chains, external ID enforcement, DescribeServices, GetFunction,
scaling and invocation remain outside this implementation. Passing local
configuration checks cannot establish resource access.
