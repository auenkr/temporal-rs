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
- [namespace.md](namespace.md): namespace registry and cluster metadata, for all services
- [m8-namespace-replication.md](m8-namespace-replication.md): consumer and executor of namespace replication tasks, DLQ, differences from Go
- [searchattribute.md](searchattribute.md): names, types and values of search attributes, mappers, validator
- [client.md](client.md): clients of the services: how to use them, routing, differences from Go
- [chasm.md](chasm.md): CHASM persisted format, Rust design of the component tree, steps of the port
- [frontend.md](frontend.md): RPC and HTTP route status, interceptor order, tokens
- [validation.md](validation.md): request checks shared by services, URL parsing, comparison with Go
- [matching.md](matching.md): design of the matching service, rules against lost tasks, concurrency, status
- [schedule.md](schedule.md): schedule specs and time zones, for the scheduler workflow, CHASM and the frontend
- [workflow-runtime.md](workflow-runtime.md): the runtime for system workflows that Go and Rust workers can take over from each other, and the scheduler workflow on it
- [history.md](history.md): history service architecture, invariants, stages of the port, gaps
- [m9-scanner.md](m9-scanner.md): the scanner that deletes expired tasks and old task queues, how to register it
- [history-coverage-audit.md](history-coverage-audit.md): HistoryService 79-RPC coverage at 68ee3ba3c, paired vs untested gaps, evidence runs

Rules: record facts verified from Go source or a CI run (cite path or run URL). Mark guesses as guesses.
Delete statements that turn out to be wrong.
