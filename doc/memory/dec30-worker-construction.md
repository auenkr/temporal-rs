# Combined Worker construction

Revision `8043e9e14` combines [restore startup](worker-restore-startup-routing.md), [retention construction](worker-retention-construction.md) and the [mixed ring fixture](worker-restore-mixed-ring.md). Restore and retention enter the same scoped builder with independent optional arguments. The default path supplies neither. The scheduler and batch namespace, global namespace and replication opt-ins retain their previous activation rules.

[Actions job 162791417359](https://github.com/auenkr/temporal-rs/actions/runs/52608231238/job/162791417359) passed on disposable revision `9942e8591`. Only the workflow changed. The runner built the server before appending a test-only assertion to the Worker module and restored that module before running the lifecycle checks.

All five guard tests passed. The activation assertion checked no settings, each of the three restore selectors alone, the deployment selector alone and the positive global and batch controls. The other tests covered retention scope and switches, SQL connection overrides, remote restore scope and lookup retry policy.

The unmodified server passed the single target, eager list and late discovery paths on separate PostgreSQL databases. [Artifact 18180884275](https://github.com/auenkr/temporal-rs/actions/runs/52608231238/artifacts/18180884275) contains the guard and lifecycle logs. The comparison did not inject a live retention Admin client, exercise mixed transfer or enable default polling.
