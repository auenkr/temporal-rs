# Restore Worker provider dependencies

[Actions 52578636879, job 162689390699](https://github.com/auenkr/temporal-rs/actions/runs/52578636879/job/162689390699) passed at 04b3a5805288bdc4e523c180bb69f275af411a6b over 0d077340d. Artifact restore-completion 18170725009 retains the Go and Rust traces, checkpoints, pin and format patch. The final worker-restore-completion.yml is manual only.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 injects a metrics handler into restore activities. The Rust page provider now takes the shared Worker handler at both construction sites and passes it to each execution refresher. The counter definitions already existed. Refresh failures increment namespace_restore_refresh_failure once per retryable Admin error. DataLoss and InvalidArgument increment namespace_restore_skipped for each rejecting cluster. Both use only target_cluster as a new tag. Success, a gone execution and a registry lookup failure do not increment either counter. The History-side throttling counter belongs to History.

All 12 counter traces matched the Go recorder exactly, alongside 12 call traces and 15 completion cases. Two clusters rejecting one execution emitted two skip samples and one skipped execution. Interruption and resume verified that a previous skip was not counted again and a standby retry emitted one failure. Six focused Rust tests passed, the scoped server checked with worker-batch, and Go decoded the Rust heartbeat. These checks use recording dependencies. They do not verify a live metrics exporter or actual remote clusters.

## Combined Worker audit

At origin/main b4d3a054845b10f118d76b12aa07c155ccc95c20, both constructor call sites, the affected restore sources, the Go pin and the focused workflow matched the original base. The integration branch carries only the final delta. The focused run predates that base transfer. No combined rerun was dispatched.

- Worker build still supplies None to build_with_restore. Global requires an isolated evals-restore- control namespace, explicit provider injection and a complete queue manifest. Keep deployment, scanner, parent and restore guards.
- The router pins existing registered local UUIDs at construction. Stock jobs would need a provider for namespaces created or restored after startup, including deleted or renamed target handling. An arbitrary job must never broaden the scoped allowlist.
- The scoped Admin resolver rejects remote destinations. Global restores need cluster-aware Admin resolution and verified active-first refresh, peer removal, failover and failed-close behavior on real peers. The recorded two-cluster traces exercise the algorithm only.
- Visibility uses the scoped schedule store factory. Full deployed search attribute and CHASM mapper coverage remains unverified. Go also supplies ordinary and throttled logging for skipped and stuck executions. These counters do not implement those logs.
- The shared Go default queue receives namespace deletion and migration work alongside restore and DLQ. Rust's scoped deletion metadata activities and optional migration readers do not supply that full queue. Enabling stock polling before all handlers and placement agree risks consuming unsupported tasks.

The independent Worker provider and queue registration evidence remains in worker-restore-prepoll.md and worker-restore-compete.md. No activation, batch, deployment, scanner or shared startup selector changed here.
