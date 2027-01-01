# Isolated ECS and Lambda lifecycle requests

[Actions 53029822826](https://github.com/auenkr/temporal-rs/actions/runs/53029822826)
passed on 10abb539be98c9d71c0b4789a6ac484bdea56b1f from 7ade6fcc4.
Use deployment-provider.yml with controller_lifecycle=contract and public_delete=false.
[Artifact 18355713315](https://github.com/auenkr/temporal-rs/actions/runs/53029822826/artifacts/18355713315)
contains module.txt, provider.log, matching go.txt and rust.txt, pinned sources
and the gofmt/rustfmt patch applied afterward.

Go 6f1263af4e13f70502187053004d4680d582e043 uses auto-scaled-workers
782664acf475. The runner copies the pinned providers, registry and errors
into a disposable package and replaces SDK configuration loading with
anonymous credentials, an in-memory HTTP client and a two-attempt SDK limit.
The [Go fixture](../../evals/worker/testdata/controller_aws_test.go) uses
role-free test instances to reach the SDK without IAM. It inspects serialized
requests. The [Rust model](../../rust/evals/controller_aws.rs) compares
operation outcomes, request counts and resulting state across 12 cases.

- DescribeServices accepted ACTIVE and rejected DRAINING. GetFunction
  accepted success and rejected ResourceNotFoundException.
- UpdateService sent cluster fixture, service example and desiredCount 7.
  Two explicit calls and a single call retried after acceptance followed by
  HTTP 503 each produced two requests and a final desired count of seven.
  Persistent throttling exhausted both attempts with no state change.
- Invoke sent Event with an empty body. Two explicit calls and the same
  simulated lost acknowledgement each accepted two events. Access denial
  stopped after one request with zero events. Do not infer exactly-once
  delivery from a successful SDK return.
- ECS invocation and Lambda resizing were unsupported with zero requests.

These are SDK retries against synthetic responses. The model does not prove
Temporal activity retries, real delivery, IAM enforcement, production Rust
execution or absence of secondary ECS effects. No cloud access or resources
were needed. [Runtime validation](worker-controller-aws-validation.md)
still fails closed at live access. Capacity stays 100 and shared polling
remains disabled.
