# Matching handler telemetry

Pinned Go 6f1263af uses PollWorkflowTaskQueue as the forwarded Nexus operation. Forwarding adds one queue-scoped `forwarded_per_tl` and one service `forwarded` tagged AddWorkflowTask regardless of operation. Only the initial Nexus poll counts toward `nexus_task_requests`. Completion and failure each count once. Unknown namespace and client use `_unknown_`. Worker command queues set `is_internal=true`.

Manual Matching input `telemetry=true` overlays the pinned Go package with the capture fixture in evals/matching-telemetry. It compares names, counts, values, tags, five defaults, five overrides and a zero-rate decision with the Rust recorder. The Rust fixture exercises the metric helpers. Go uses its poll handler and response metric helper. This is service-level instrumentation coverage. It does not capture a scrape of a running cluster.

Worker config eligibility is first registration only. A nonpositive interval suppresses metrics, disabling keeps the previous timestamp, and shutdown resets it. Matching replication events are opt-in. Each root call gets its own ID and owner writes are observed at batch completion even if the waiting caller has gone away. Rust uses structured tracing. OpenTelemetry log transport, full worker platform normalization and all Go merge diagnostic fields remain outside this evidence.
