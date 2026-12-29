# Restore and DLQ on the scoped default queue

[Actions 52571801851, job 162665557222](https://github.com/auenkr/temporal-rs/actions/runs/52571801851/job/162665557222) passed on 423749f735d402d89a95f31cbcee7d74912b9804 over 83434bf70. Artifact restore-live 18166947462 retains histories for all three DLQ probes plus restore checkpoint rows and tokens in route-go and route-rust. Select shared in the manual worker-restore-live.yml workflow.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 registers DLQ workflows and compatibility activity copies on default-worker-tq and uses a separate activity worker on temporal-sys-dlq-activity-tq. The Go overlay registers only restore and this DLQ component in evals-restore-control. Rust already composes these registrations. A runner-only assertion inspects the actual Rust registries before polling and requires one default queue, the restore workflow and both restore activities there, and no misplaced copies. Existing queue checks still run.

Go PID 31819 passed in 7.42 seconds. Rust PID 32095 passed in 7.64 seconds. Both held distinct SQL checkpoints at 1/3 and 2/5 while the same server Worker identity handled these probes.

- The default queue DLQ workflow rejected probe-invalid with nonretryable dlq-error-type-invalid-workflow-type and scheduled no activities.
- A separate SDK workflow-only driver dispatched dlq-read-tasks-activity once on each queue. Both attempts reached the expected server identity and failed with nonretryable dlq-error-type-invalid-request and the pinned invalid category cause. No delete or re-enqueue operations ran.
- Both checkpoint payloads still matched before release. The five-execution restore finished first while the three-execution checkpoint remained unchanged. Both finished with zero skips and drained their rows. All restore activities used default-worker-tq. The original system jobs stayed pending until cleanup.

Only the disposable fixtures changed. This covers coexistence with DLQ on isolated queues, excluding the complete Go component set, competing hosts, valid DLQ mutations and stock activation. No runtime or scanner changes are required. Integrate the cumulative delta over 83434bf70 for manual-only dispatch. The final Rust fixture matches the runner-formatted blob be8f830.
