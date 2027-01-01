# Live launch identity across controller activity Workers

[Focused Actions 53031431788](https://github.com/auenkr/temporal-rs/actions/runs/53031431788)
passed on 978ad93e21d1c672a72e10fa0b4967ba060a66d6 from 562d24932.
Dispatch deployment-provider.yml with controller_lifecycle=validation and
public_delete=false. [Artifact 18356798208](https://github.com/auenkr/temporal-rs/actions/runs/53031431788/artifacts/18356798208)
contains rust-go/launch.pb, rust-go/provider.log, controller-replay.log and
runner formatting. The Temporal services use Go 6f1263af4e13f70502187053004d4680d582e043
with a disposable PostgreSQL database and isolated namespace.

The [Go driver](../../evals/worker/testdata/deployment_launch_test.go)
scheduled activities a and b in one workflow run on eval-cleanup-controller.
Each Worker independently hex-encoded the JSON array of namespace, workflow ID,
run ID and activity ID from real activity metadata. The fake provider effect
is exclusive creation of a file named by that key. Attempt one committed it
then returned a retryable LostCompletion failure carrying owner and key.
After DescribeWorkflowExecution showed attempt two and the expected failure,
the harness stopped the first Worker and replaced it during retry backoff.

- Rust PID 25757 created a. Go identity go-launch derived the same ID on
  attempt two and observed the existing file.
- Go created b. Restarted Rust PID 26019 independently derived b on attempt
  two and observed the existing file. Both IDs differed within the same run.
- Four attempts produced two effects. History confirmed both retry owners,
  attempts and preceding failures. Go replayed the closed driver history.
  Rust separately replayed 24 validation histories per owner and four
  controller histories.

The [Rust activity](../../rust/evals/controller_live_launch.rs) is injected
only into the validation runner build. This exercises live activity takeover
with a Go workflow driver and a simulated failure after the effect. It does
not test workflow ownership transfer, a hard crash, or delivery by AWS.
The [envelope adoption constraints](worker-controller-launch-key.md) remain
in force, especially the need for unique activity IDs and atomic effects.
No production registration, shared polling, capacity or legacy payload
changes. No AWS access or provisioning.
