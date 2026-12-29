# Public SDK canary strategy for Temporal

## Reference and evidence boundary

Read auenkr/cadence-rust master at 299022cddd2c19a57335a9a58871443a2250fa66 via GitHub.

- [Evaluation guide](https://github.com/auenkr/cadence-rust/blob/299022cddd2c19a57335a9a58871443a2250fa66/evals/README.md) separates compatibility, release and performance evidence.
- [Canary workflow](https://github.com/auenkr/cadence-rust/blob/299022cddd2c19a57335a9a58871443a2250fa66/.github/workflows/canary.yml) runs a bounded Go canary against both server implementations and retains open and closed observations. The final structured check determines success.
- [Checker](https://github.com/auenkr/cadence-rust/blob/299022cddd2c19a57335a9a58871443a2250fa66/evals/e2e/docker-drop-in/check_canary.py) requires at least one completion per enabled type, rejects unknown statuses, and counts unsuccessful required closes. Continued-as-new alone cannot satisfy completion. Some nested cancellation and batch targets intentionally terminate.
- [Stable evidence](https://github.com/auenkr/cadence-rust/blob/299022cddd2c19a57335a9a58871443a2250fa66/memory/evidence/stable-20261223/README.md) reports 3,506 completed required executions across 12 basic and advanced jobs on MySQL, PostgreSQL and Cassandra, with zero incomplete required executions. These are Cadence results. They do not qualify Temporal.

Basic cases are sanity, echo, signal, visibility, concurrent-execution, query, timeout, localactivity, cancellation, retry and reset. Advanced adds searchAttributes, batch, archival.history and archival.visibility. Enable advanced cases only when their prerequisites are provisioned and record exclusions explicitly.

## Temporal design and acceptance

The current ApplicationSubset in evals/internal/scenarios/application.go selects workflow_complete, workflow_activity, signal, query and visibility_list for SDK worker comparisons. Retain those checks. Build one separate public application with the official Go SDK v1.51.0 from evals/go.mod. Keep cluster launch separate from SDK workflow logic. Use identical client and application worker bytes on two fresh disposable PostgreSQL database pairs. Record revision, SDK, server hashes, service roles, executable paths and PIDs. Reject fallback and unplanned replacements.

Predeclare a nonempty fixed plan. Bound starts, workflow execution, retry attempts and visibility drain. Require each ID and actual run ID, including child and continued runs, correct results and terminal statuses, complete event sequences and matching closed visibility. Reject missing, extra, duplicate, malformed, failed or still-open executions. Verify negative controls against captured evidence. Retain failed output and diagnostics. A passing command or aggregate completion count alone cannot qualify a run.

## Further qualification

- Expand to all 16 combinations of Go and Rust Frontend, History, Matching and system Worker. Keep the application worker independent. Report each mix separately, including scoped Worker limitations.
- Exercise live rollback in disposable clusters only. Replace one process mid-workflow in each direction, verify actual ownership and peer continuity, and reconcile preexisting runs, timers, retries and child links after restart.
- Compare SQL execution and current rows, history nodes and visibility indexes with public histories. Cover additional supported stores separately.
- Run bounded soak windows with fixed arrival rates, backlog drain, resource and latency measurements, repeated failover and a complete ID ledger. Do not enable recurring schedules or access production as part of this probe.
- Use [Temporal Features](https://github.com/temporalio/features) for cross-SDK behavior and [Omes](https://github.com/temporalio/omes) for workload and performance design. A short SDK canary alone establishes neither full parity nor throughput guarantees.

This is a research and acceptance plan. Record measured Temporal outcomes separately with the tested SHA and run IDs.
