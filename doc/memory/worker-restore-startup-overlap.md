# Concurrent restore with normal startup and late discovery

Manual worker-restore-live.yml path `startup-overlap` builds on a7aefbc2f. [Actions 52607653264](https://github.com/auenkr/temporal-rs/actions/runs/52607653264/job/162789445933) passed TestRestoreLive in 10.04 seconds on 499a2a73d. Artifact restore-live 18180054816 includes visibility-barrier.patch, both SQL activity rows, both page tokens, the remaining first row and lifecycle logs.

The disposable build uses the normal Worker builder and TEMPORAL_WORKER_RESTORE_EVAL_DISCOVERY_TARGETS with two exact names. Go 6f1263af4e13f70502187053004d4680d582e043 supplies Frontend, History, Matching and Operator inputs. The workflow checks that Go services stay unchanged and that the only Rust crate file modified on the runner is the visibility adapter. Its existing test barrier limits pages to one and two executions and pauses each second listing. No registration, startup, placement or authorization code changes. The separate startup-routing mode retains unmodified server builds.

## Evidence

Matching reported workflow and activity pollers for PID 19316 before Admin confirmed evals-restore-second was absent. The same Worker handled both namespaces after registration. A single PostgreSQL query observed two distinct 170-byte tokens matching their respective listing requests.

* evals-restore-target run 01a2c389-7974-733d-895f-8f67d1cbf249 held 1/3.
* evals-restore-second run 01a2c389-7978-78d5-bff5-cd7fcbd2af41 held 2/5.

While both were paused, crossed restore IDs in both directions returned nonretryable NamespaceRestoreStopped and a valid third namespace returned nonretryable InvalidArgument. The test reread both heartbeat payloads and checked both against their saved values before release. The second restore finished 5/5 and drained while the first remained at its original checkpoint. The first then finished 3/3 and both rows drained. Each result retained its own start timestamp and agreed with its memo with zero skips.

The excluded namespace returned InvalidArgument before binding, after binding, during overlap, after the second completed and after both drained. Its Admin restore record and config version stayed unchanged. The original system jobs remained pending. This checks one live scoped Rust Worker with local targets. It excludes restart, simultaneous first binding of one name, remote clusters and stock system polling.
