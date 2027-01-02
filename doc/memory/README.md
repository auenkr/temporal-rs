# Shared memory

Read this directory before starting work; update it before finishing. One topic per file.

- [plan.md](plan.md): milestones, acceptance gates, current status
- [compat-contracts.md](compat-contracts.md): what must match Go exactly
- [workspace.md](workspace.md): crate layout and the server binary
- [protobuf.md](protobuf.md): where protos come from, generated code, unknown fields
- [ci-and-evals.md](ci-and-evals.md): how to run CI and evals, and pitfalls
- [membership.md](membership.md): TChannel and ringpop wire formats, SWIM rules, hash ring, Temporal labels
- [common.md](common.md): configuration and common libraries, what is compared with Go, request headers
- [persistence.md](persistence.md): store status by entity, differences from Go, how the stores are tested
- [cassandra-startup.md](cassandra-startup.md): which services and settings start on Cassandra, lost replies, evidence and gaps
- [namespace.md](namespace.md): namespace registry and cluster metadata, for all services
- [m8-namespace-replication.md](m8-namespace-replication.md): consumer and executor of namespace replication tasks, DLQ, differences from Go
- [searchattribute.md](searchattribute.md): names, types and values of search attributes, mappers, validator
- [client.md](client.md): clients of the services: how to use them, routing, differences from Go
- [chasm.md](chasm.md): CHASM persisted format, Rust design of the component tree, steps of the port
- [Frontend API readiness](frontend-api-readiness.md) — prioritized rollout checks and evidence through `b48b96bcf`
- [frontend.md](frontend.md): RPC and HTTP route status, interceptor order, tokens
- [validation.md](validation.md): request checks shared by services, URL parsing, comparison with Go
- [matching.md](matching.md): design of the matching service, rules against lost tasks, concurrency, status
- [schedule.md](schedule.md): schedule specs and time zones, for the scheduler workflow, CHASM and the frontend
- [schedule-catchup-window.md](schedule-catchup-window.md): how V1 and CHASM resolve persisted catch-up windows, which differ, and the comparisons with Go
- [schedule-retry-handover.md](schedule-retry-handover.md): how CHASM schedule starts are retried and dropped, and what Go and Rust can hand each other mid-retry
- [schedule-jitter.md](schedule-jitter.md): schedules from Go's SDK in CHASM: jitter, default overlap policy, and NotFound for the placeholder of a workflow
- [workflow-runtime.md](workflow-runtime.md): the runtime for system workflows that Go and Rust workers can take over from each other, and the scheduler workflow on it
- [history.md](history.md): history service architecture, invariants, stages of the port, gaps
- [History RPC inventory](history-rpc-inventory.md) covers paired evidence and gaps at 64a6a9a5f.
- [m9-scanner.md](m9-scanner.md): the scanner that deletes expired tasks and old task queues, how to register it

Rules: record facts verified from Go source or a CI run (cite path or run URL). Mark guesses as guesses.
Delete statements that turn out to be wrong.
