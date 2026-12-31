# Worker process loss after a launch effect

[Focused Actions 53035192169](https://github.com/auenkr/temporal-rs/actions/runs/53035192169)
passed at bd4975f6f43547e070341076e8c93309e4dfbdb7 from 77519df2f.
Use deployment-provider.yml with controller_lifecycle=validation and public_delete=false.
[Artifact 18359645886](https://github.com/auenkr/temporal-rs/actions/runs/53035192169/artifacts/18359645886)
includes rust-go/provider.log, launch-crash.pb and its run ID, the ready
markers, six launch-effects files, launch-replay.log and runner formatting.

The [harness](../../evals/worker/testdata/deployment_launch_test.go) retained
both [application failure controls](worker-controller-rust-launch.md).
The third run 01a2cdde-9e96-72f3-ab5d-e8e8e6cee994 blocked each first
attempt after exclusive file creation and sync of both file and directory.
Before killing each Worker the harness checked a marker containing the
expected key and Temporal's STARTED state on attempt one.

1. Rust PID 25135 committed a and was killed. Go PID 25276 observed the
   existing effect on attempt two, completed a and scheduled b.
2. Go committed b and was killed. Rust PID 25560 recovered b on attempt
   two and completed the workflow. Both retries had a start-to-close timeout
   in history. The workflow task owners were Rust, Go and Rust in order.

Four crash-case attempts produced two effects. All three runs together
produced six files for twelve attempts. Go replayed each closed history,
and the [Rust fixture](../../rust/evals/controller_live_launch.rs) replayed
the same three histories offline. The run ID kept the same activity IDs
distinct across workflow executions.

The file itself is the fake effect. Workers shared the runner filesystem.
This verifies process loss before acknowledgement, without testing host
loss, independent storage failure or atomicity of real external effects.
The [launch ID adoption constraints](worker-controller-launch-key.md)
remain applicable. Production defaults stayed unchanged. No AWS access
or provisioning occurred.
