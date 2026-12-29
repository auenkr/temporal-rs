# Standalone Nexus outbound deadlines

[Actions 52567470526](https://github.com/auenkr/temporal-rs/actions/runs/52567470526) passed on eb7941047, job 162650448625, artifact 18163274888. Pinned Go 6f1263af4e13f70502187053004d4680d582e043. Apply runtime ac42e852b and comparison b1ba2cf55 from wip/dec29-acb703-nexus-deadlines after 4612b408b. Skip the push trigger and restoration. This branch is independent of the sanitized callback fixture. Use history-nexus-deadlines.yml for a disposable PostgreSQL and loopback run.

## Decision

Go starts the 11-second CHASM outbound budget before loading mutable state in service/history/outbound_queue_active_task_executor.go. In chasm/lib/nexusoperation/task_handler_base.go, setupCallContext subtracts the source namespace's nexusoperation.request.stateAccessBuffer (default one second). newInvocation checks the remaining operation time before checking the task budget. A fixed ten seconds missed setup time, namespace overrides and the distinction between these outcomes.

Rust now charges preparation and endpoint lookup against the outbound budget, reserves the configured buffer and caps the request by the operation limit. For start, schedule-to-start takes precedence over schedule-to-close. For cancellation, take the earlier remaining start-to-close or schedule-to-close, preferring start-to-close on ties. A short operation produces a terminal typed timeout. A short task or expired HTTP attempt produces a retryable ServerFailureInfo with message `request timed out`. No request is sent below the minimum. Legacy HSM helpers and endpoint guards are unchanged.

## Evidence

The fixture reserves seven seconds by default and ten seconds for evals-deadline-short. It checks HTTP Request-Timeout values in a one-second window below the expected cap, verifies outcome fields through Describe and compares SQL version and transition counts across owners.

| Case | Go observed | Rust observed | SQL version / transition |
| --- | --- | --- | --- |
| Four-second budget, start and cancel | 3991 / 3999 ms | 3997 / 3998 ms | 5 / 4 |
| Three-second operation caps, start and cancel | 2990 / 2943 ms | 2989 / 2936 ms | 5 / 4 |
| Short task | zero HTTP calls, backoff | zero HTTP calls, backoff | 3 / 2 |
| Both short | zero calls, schedule-to-start timeout | zero calls, schedule-to-start timeout | 3 / 2 |
| Stalled start | one call, backoff after 4.032 s | one call, backoff after 4.051 s | 3 / 2 |

The Rust chasm_deadline_precedence test also passed, including cancellation ties and the exact minimum. The paired comparison observes first attempts on external loopback targets. It does not wait for a retry, force slow persistence, exercise the internal system endpoint or prove exact timing on every transport. Rust reserves time for saving without canceling an in-progress database write at eleven seconds. Negative configured buffers are clamped to zero.
