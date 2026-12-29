# Scoped local restore through normal Worker construction

Base 77fc0f226 includes the combined provider, metrics and registration guards. The remaining dependency was selection in worker::build, which always supplied None even for an isolated restore namespace.

With worker-batch enabled, set TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE to an existing dedicated local control namespace and TEMPORAL_WORKER_RESTORE_EVAL_TARGET to a different existing local target. Both require the evals-restore- prefix. The selector alone does not enable the service. Its absence preserves the no-provider path. A present selector uses build_scoped to pin the target UUID before queue registration and continues through build_with_restore and build_global. No environment variable selects discovery, wildcard routing or a remote peer here.

## Live evidence

[Actions 52604078326](https://github.com/auenkr/temporal-rs/actions/runs/52604078326/job/162777194630) passed on 321dfba03. Artifact restore-live 18180987129 includes all eight rejection logs. Manual worker-restore-live.yml path startup checks the tracked Rust crates and Go services against HEAD before building. Neither server receives a registration patch. Go 6f1263af4e13f70502187053004d4680d582e043 supplies Frontend, Matching, History and the original Operator job on disposable PostgreSQL.

Eight separate Worker launches rejected an empty target, system target, control as target, wildcard, missing namespace, batch combination, replication combination and system control. Rust PID 18866 rejected a system UUID job without changing the pending restore. Its valid scoped copy completed RefreshExecutions and CompleteRestore on attempt one. Result and memo agreed on three processed, zero skipped. No activity row remained. Admin reported restore c76c6578-5f49-467a-abc1-727c023ee432 completed at version 2 with a close timestamp. The original system job stayed pending through verification.

## Integration

Keep the selector in build and the no-provider fallback. Preserve the scanner owner's build_with_restore delegation, deployment checks and any mixed-transfer workflow options. This run covers one existing local target under explicit eval configuration. Stock system polling, arbitrary job routing, automatic remote selection and combined scanner activation remain outside this evidence.
