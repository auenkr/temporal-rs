# Workflow heartbeat notification metrics: source audit

## Isolated candidate on deacedc6 (verification pending)

`t3/history-heartbeat-metrics-run` instruments the existing delivery path.
Count all eligible events in the committed suffix and first-input eligibility
before rollout. New buffered Update admissions count at clean release, not on
duplicate lookup. The notifier now receives the event's Go shorthand or
`UpdateAdmitted`. The sender records namespace/event-tagged results, bounded
Nexus classifications, balanced stage counters and RPC-only elapsed time.
No new retry, durable task, capability gate or change to the delivery deadline.
The standard Rust client is initialized at startup and encoding is infallible;
there is no corresponding pre-RPC `internal_error` path to manufacture.

One isolated Actions run requests five pinned Go capture tests (without the
overlay), three Rust sender tests, the existing 13-cell comparison per owner
and both History regressions. The rollback test also checks zero samples on
conflict, one on retry and two more buffered events with no second first-input
count or send. See `go-metrics.trace`, `rust-metrics.trace`, `rollback.trace`
and owner traces. This compares capture assertions and delivery independently,
not live exporter output. Update admission and task cancellation during a send
are not directly exercised by the new tests. The audit below describes the
pre-change sender. Do not merge the branch-specific trigger into M2.

Pinned Go 6f1263af versus M2 candidate deacedc6. Source inspection only;
delivery traces do not verify exported metrics. All five Go definitions in
`go/common/metrics/metric_defs.go:1419` already exist with the same names and
kinds in `rust/crates/temporal-common/src/metrics/defs.rs:1184`. Only results
are emitted by the Rust sender. Do not create new definitions.

## Recording points

All names have prefix `workflow_heartbeat_notification_`. Tags below are
explicit additions to the inherited handler, not an exhaustive exporter label set.

| Suffix | Pinned Go | Rust candidate |
| --- | --- | --- |
| `buffered_input` | Counter +1 for **each** newly eligible event after a successful active write behind a started task, including later inputs and rollout 0. `operation=WorkflowContext`, `namespace`, `event_type`. | Missing. The cache notifier only sees first candidates; adding this inside the sender would undercount. |
| `estimated_first_buffered_input` | Counter +1 for the first eligible event of the new batch only if no earlier eligible buffer or current unsent Update; same tags, before rollout. | Missing. |
| `results` | Counter +1 with `namespace`, `event_type`, `result` on build rejection or dispatch outcome. | Counter +1 with `namespace` and `result`; no trigger type, several values differ below. |
| `dispatch_inflight` | Counter +1 at detached goroutine entry and +1 on deferred exit, `stage=start` or `stage=complete` on the shard handler, not a gauge. | Missing both stages. |
| `dispatch_latency` | Timer around the Matching call only, including RPC errors and timeouts, with `namespace` and `event_type`. No sample for skipped dispatch or setup failure. | Missing. |

Go references: `service/history/workflow/context.go:145,1127`,
`service/history/workflow/workflow_heartbeat_notification.go:107,171,249,304`.
Use the first eligible event's Go `EventType.String()` spelling, not an integer
or screaming-snake protobuf identifier. `service/history/api/updateworkflow/api.go:123`
counts each buffered admission separately under synthetic `UpdateAdmitted`;
this is not a persisted `WorkflowExecutionUpdateAdmitted` event. Rust's
`engine/updates.rs` release flag only represents a first transition. Carry
the trigger through the lease and detached sender; do not infer it from the
last buffered event. Keep counting separate from delivery eligibility.

## Result differences

Compare `go/common/metrics/tags.go:297`, `go/common/nexus/dispatch_outcome.go:99,258`
and Go WHN lines 304–398 with `temporal-server/src/services/history/heartbeat.rs:38,107`.

| Case | Go `result` | Rust `result` |
| --- | --- | --- |
| No control queue / token build failure | `whn_not_supported` / `whn_build_error` | `not_supported` / `build_error` |
| Client lookup or command encoding failure | `internal_error` before RPC | No analogous sender branch: shared client constructed at startup; infallible encoder API. Not evidence of a live outage mismatch. |
| Handler failure or deprecated handler error | `handler_error:<bounded type>`; unknown or missing type uses `UNKNOWN` | `worker_error` |
| Operation failure / deprecated operation error | `failure` / `operation_error` | `worker_error` |
| Async start success without WHN payload | `async_success` | `worker_error` |
| Missing outer outcome or wrong response variant | `handler_error:EMPTY_OUTCOME` | `invalid_response`; missing inner start variant gives `worker_error` |

RPC deadline and Matching request timeout map to `dispatch_timeout` in both;
other RPC errors map to `dispatch_error`. Malformed synchronous payloads use
`invalid_response`. Typed accepted, unspecified and both mismatch outcomes
agree by source. Go logs selected failures and token mismatches; the Rust
sender does not. Avoid copying raw tokens into logs or labels.

## Existing Rust conventions and future checks

- Use `Handler::with_tags`, `tags::operation(names::WORKFLOW_CONTEXT_SCOPE)`,
  `tags::namespace`, `tags::event_type` and existing `defs::*` instruments.
  `services/history/worker_commands.rs:139` demonstrates `record_with` and
  `Tag::new`; use `result` and `stage`, not the separate `outcome` label of
  durable worker commands. Bound handler types; never tag run IDs or queues.
- `temporal-history/src/shard/write.rs:210` uses `Instant` and records
  `elapsed().into()`. Time the RPC through local timeout, not token encoding
  or result decoding. Balance completion with a drop guard inside the task.
- Follow `shard/tests/context.rs:1189` for recorded samples, tag assertions
  and `RecordedValue::Timer`. Two eligible signals on one started task should
  yield input/first counts 2/1 even at rollout 0, with zero results or RPCs
  there. Enabled unsupported: one `whn_not_supported`, no stages or latency.
  Enabled capable: one start, one complete, one latency and one tagged result
  for success, stall or Unavailable. A failed write contributes no input;
  retry after rollback counts once. Check mixed event types and Update-first
  suppression independently. These are proposed checks, not executed evidence.
