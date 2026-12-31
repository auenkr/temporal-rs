# Rust deployment registration and rollback with an active pinned batch

[Focused Actions 52942107022](https://github.com/auenkr/temporal-rs/actions/runs/52942107022) passed at `929fd7f4b7c7f04b4145dafebc018ccd30f5033f` above `3653070b8`. Select only `rust_registration=true` in worker-query-ledger.yml.

Rust was the only system Worker throughout. The worker-batch build used the existing [registration provider](worker-deployment-provider.md) with TEMPORAL_WORKER_DEPLOYMENT_REGISTRATION_EVAL and TEMPORAL_WORKER_BATCH_NAMESPACE both set to evals-deployment-batchpin. The two deployment workflows were absent before the Go SDK coordinator began polling. Their first-run histories showed three deployment and four version workflow task completions, all owned by temporal-system@rust-worker-27107@evals-deployment-batchpin. No registration task failures were observed.

[Initial run 52940042709](https://github.com/auenkr/temporal-rs/actions/runs/52940042709) admitted the pin but an immediate read of the deployment parent found no completed tasks. The corrected probe waits up to 35 seconds per canonical first run for ownership evidence. Admission alone does not prove which Worker processed registration.

## Rollback sequence

1. With the child paused after its first acknowledged cancellation, stop the compatible coordinator. Replace the disposable pinned Go Frontend with the stock Go binary (PID 27234 to 27293). The running parent retained batchprobe:v1 on temporal-sys-per-ns-tq. The default single open batch limit rejected rollback-job with ConcurrentLimit once visibility showed one open job.
2. Restart the Rust system Worker, release the child and leave only legacy system polling available for ten seconds. The parent task stayed scheduled. Only the original and replacement compatible coordinator identities appeared on parent tasks. The fresh same-version reader drained one child with two attributed requests, no legacy activity, no failed or timed-out parent tasks and public 2/2.
3. After visibility drained, the stock Frontend accepted rollback-job with the same two fresh target runs. No override was present. The replacement Rust system Worker completed the legacy path with one batch activity, no child, two successes and zero errors. Public counts matched.

The Rust eval provider supported registration and restart for this case. Production still lacks automatic batch pin selection and default deployment provider activation. Go provided Frontend, History, Matching and SDK coordinator and child execution. The separate [Rust admission probe](worker-batch-rust-pin.md) covers Rust Frontend forwarding. This run did not test a fully Rust cluster, parallel admission beyond the default limit, deployment deletion or recovery without compatible readers. Keep the pin and compatible capacity until existing work drains. Running progress still showed 0/0. No production defaults or strict checks changed.
