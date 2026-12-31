# Scoped current-version demotion by signal

[Focused Actions 52968134076](https://github.com/auenkr/temporal-rs/actions/runs/52968134076) passed at `db2609d68dd7b8fdca9aded564848743a56d5253` above `de29f7d47`. Run deployment-provider.yml with demotion=true and all other defaults. [Artifact 18331459041](https://github.com/auenkr/temporal-rs/actions/runs/52968134076/artifacts/18331459041) holds both provider logs, namespaces, four histories, replay results and an empty runner formatting patch. Go pin was 6f1263af4e13f70502187053004d4680d582e043.

The [scoped provider](../../rust/crates/temporal-worker/src/components.rs) formerly rejected matching.enableWorkerDeploymentVersionDemotionSignal. It now binds the global getter for the isolated registration and deletion provider. The deletion opt-in supplies real drainage dependencies. The [parent](../../rust/crates/temporal-worker/src/deployment/workflow/parent.rs) samples the getter inside version-demotion-signal-enabled following pinned Go's commit-routing-first and version-demotion-signal-dynamic-config markers. The default flag stays false. The default capacity stays 100, revision 2 and the dedicated namespace checks remain required, and shared polling stays disabled.

The [live eval](../../evals/worker/testdata/deployment_demotion_test.go) promotes provider.build on two registered queues, replaces the system Worker, sets current to __unversioned__, then replaces the Worker again during the three-minute grace timer. Both workflow chains retained their first run IDs. Go Frontend, History and Matching kept their original PIDs.

- Go → Rust → Go took 190.51 seconds. Rust PID 23878 handled demotion and the Matching write. Go PID 23932 took over drainage.
- Rust → Go → Rust took 190.42 seconds. Go PID 26025 handled demotion and the Matching write. Rust PID 26078 took over drainage.

Each history pair contained one demote-version send and one receipt with identical routing payload, one two-queue revision 2 write and one propagation acknowledgement. The initiating and receiving workflow tasks and write completion matched the replacement identity. SyncWorkerDeploymentVersion was limited to promotion. Parent and Matching settled at Draining and then Drained on revision 2 with no pending propagation. Both replayers accepted all four closed signal histories with their demotion getters set to false.

[Initial run 52965953296](https://github.com/auenkr/temporal-rs/actions/runs/52965953296) passed live ownership and Go replay. Rust replay rejected the placeholder namespace in the external signal command. Preserve the disposable namespace with each history and pass it into replay. No command comparison was relaxed.

This covers current-to-unversioned demotion without a ramp. Versioned ramp replacement, switching directly between current builds, live flag reload and failed delivery recovery remain unverified.
