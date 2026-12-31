# Rust launch workflow takeover and cross-SDK replay

[Focused Actions 53033349413](https://github.com/auenkr/temporal-rs/actions/runs/53033349413)
passed at 03c663e7841f81b3653c7ddfa9c633b0e54826fb from 44870ceb7.
Use deployment-provider.yml with controller_lifecycle=validation and public_delete=false.
[Artifact 18357728006](https://github.com/auenkr/temporal-rs/actions/runs/53033349413/artifacts/18357728006)
includes rust-go/provider.log, launch.pb and launch-rust.pb with their .run
files, launch-replay.log, controller-replay.log and runner formatting.
Go services were pinned to 6f1263af4e13f70502187053004d4680d582e043.

The [Go control](../../evals/worker/testdata/deployment_launch_test.go)
retains the [original activity takeover](worker-controller-live-launch.md)
with a separate Go workflow queue. Run 01a2cdd2-b947-74cb-afdb-01165bb104d9
kept all three workflow tasks on Go. Run 01a2cdd3-1786-7acd-b977-617bc4d72158
put workflow and activity tasks on the same isolated controller queue.
History confirmed all three workflow owners in order.

1. Rust PID 26206 scheduled a and created its fake effect before reporting
   a retryable lost completion.
2. Go go-launch retried a, found the existing effect, replayed the workflow,
   scheduled b and created its effect before reporting the same failure.
3. Rust PID 26501 retried b, found its effect, reconstructed workflow state
   from history and completed with both expected owner and launch ID results.

Both runs reused workflow ID eval-launch and activity IDs a and b. Run ID
separated their keys in a shared directory. Eight attempts produced four
exclusive file creations. Go replayed both closed workflows, and the
[Rust driver](../../rust/evals/controller_live_launch.rs) replayed both
using the recorded run IDs. Rust also replayed 48 validation histories
and four cleanup histories. No workflow task failure was accepted.

The runner injects this fixture only for isolated validation. It tests
workflow and activity takeover after committed application failures.
It does not cover hard crashes, arbitrary external effects, or the full
production scaling workflow. The [launch ID constraints](worker-controller-launch-key.md)
still apply. Production defaults, legacy payloads and shared polling are
unchanged. No AWS access or provisioning was involved.
