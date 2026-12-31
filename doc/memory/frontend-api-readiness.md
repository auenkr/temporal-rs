# Frontend API migration readiness

Snapshot through `b48b96bcf` on 2026-12-31, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`.

**Decision** — The evidence supports swapping Frontend in the tested configurations.
Keep unrestricted rollout open. Namespace DLQ refill can hide persisted tasks,
and several checks depend on specific peer implementations or test providers.
A checked item records a completed observation at its linked revision. Open items
give the evidence needed to close a gap. Priorities below are rollout recommendations.

## P0 — Protect durable state and verify the target deployment

- [ ] **Observed divergence.** Gate destructive namespace DLQ administration.
  [Refill control](https://github.com/auenkr/temporal-rs/actions/runs/52009389016)
  found three physical rows but only ID 2 visible after all-Go or Go-first
  merge and after either purge. Rust-first merge exposed IDs 0, 1 and 2.
  Require a recovery decision and agreement on acknowledgments, physical rows
  and fresh listings across both swap orders before enabling this path.
  Use the [read-only diagnostic and precautions](m5-frontend-admin-dlq.md)
  if affected. Preserve the snapshot and avoid automatic ack resets.
  This finding concerns namespace replication, separate from History DLQ jobs.
- [ ] **Deployment evidence.** Require the intended listener, peer versions,
  feature gates and storage backend to pass the deployment's required methods
  together. The [single-cluster inventory](https://github.com/auenkr/temporal-rs/actions/runs/52007732611)
  remained red on its strict check. Retain that result alongside the aggregate.
  Verify response details and persisted effects for critical writes after rollback.
- [x] **Live lifecycle.** [SDK handoff](https://github.com/auenkr/temporal-rs/actions/runs/51999233232)
  kept an official Rust SDK worker across SIGTERM and SIGKILL replacements,
  with one durable run and replay. [History, Matching and Worker stayed Go](m4-frontend-acceptance.md).
  [Membership startup](https://github.com/auenkr/temporal-rs/actions/runs/52963863244)
  checked delayed initialization, fatal failure and shutdown while blocked.
  [Local readiness](sql-visibility-production-chasm.md) leaves network partitions,
  remote resolver convergence and internal TLS outside that fixture.

## P1 — Check API behavior beyond method availability

- [x] **Live public gRPC inventory.** The [aggregate](https://github.com/auenkr/temporal-rs/actions/runs/52010946047)
  paired calls on port 7233 across local, remote Admin and bootstrap fixtures
  at `bf057affc` with Go peers. [Trace rules and artifacts](frontend-trace.md)
  count each method once. HTTP, internal listeners and SDK checks are separate.
  Keep this denominator tied to that revision.

  | Service | Paired OK | Go rejection only | Total |
  | --- | ---: | ---: | ---: |
  | Workflow | 115 | 8 | 123 |
  | Operator | 15 | 0 | 15 |
  | Admin | 51 | 1 | 52 |
  | Total | 181 | 9 | 190 |

- [x] **Source and live rejection parity.** [Pinned handlers](frontend-go-limited.md)
  have no success path for five deprecated deployment methods, FetchWorkerConfig,
  UpdateWorkerConfig, TriggerWorkflowRule and Admin ResendReplicationTasks.
  [Typed status checks](https://github.com/auenkr/temporal-rs/actions/runs/52007732497)
  compared 47 calls per side including namespace precedence. Revisit these nine
  when the Go pin changes. The other 181 each have at least one paired success.
- [x] **Live delayed starts.** [Concurrent distinct requests](https://github.com/auenkr/temporal-rs/actions/runs/52992794662)
  and [controlled Rust creation](https://github.com/auenkr/temporal-rs/actions/runs/52993997631)
  covered both backoff settings and both History implementations. Each burst
  produced one run, four signals and nine events. [Timing and retry cases](frontend-delayed-workflow-requests.md)
  distinguish forced creator order from unconstrained races.
- [x] **Live Update-with-Start.** [Accepted links](https://github.com/auenkr/temporal-rs/actions/runs/53010886382),
  [rejections and attachments](https://github.com/auenkr/temporal-rs/actions/runs/53012631775)
  and [legacy handoffs](https://github.com/auenkr/temporal-rs/actions/runs/53014050990)
  cover replay and History replacement. All 16 ADMITTED replies in the legacy
  fixture omitted links and outcomes. The [Go baseline](https://github.com/auenkr/temporal-rs/actions/runs/53015577390)
  and [Rust History fix](https://github.com/auenkr/temporal-rs/actions/runs/53017647363)
  matched through both Frontends on the configured 512-byte header boundary,
  zero rejected rows and corrected 511-byte replay.
- [x] **Cancellation follow-up after the snapshot.** [Focused Actions 53029904350](https://github.com/auenkr/temporal-rs/actions/runs/53029904350)
  passed eight Update-with-Start cases at ADMITTED and ACCEPTED through
  both Frontends with Go and Rust History. Corrected retries attached to
  the original run. All 48 missing-update status checks matched pinned Go
  after the [quoted ID fix](frontend-workflow-id-policies.md#update-with-start-cancellation-and-missing-update-polling).
  [Multi-operation wait probes](frontend-workflow-id-policies.md#multi-operation-wait-cleanup)
  verified all eight canceled waits exited within five seconds before retry.
  Subsequent updates completed once.
- [x] **Frontend process loss before acceptance.** [Four isolated replacements](frontend-workflow-id-policies.md#frontend-loss-after-admission-and-before-acceptance)
  preserved admission on the surviving listener. Waiters exited before
  restart and retries attached without duplicating effects.
- [x] **History loss before acceptance.** [Four cross-language replacements](frontend-workflow-id-policies.md#history-loss-after-admission-and-before-acceptance)
  lost the volatile admission. The same request restored it on the original
  run. Replacement waiters exited and each update completed once.
- [x] **History loss before admission.** [Four exact-ID retries](frontend-workflow-id-policies.md#history-failure-before-update-admission)
  started with zero execution rows and no pending wait. Each produced one
  durable completion with all observed wait entries accounted for.
- [x] **Cancellation and reset retries.** [Four Frontend replacements](frontend-start.md#cancellation-and-reset-after-frontend-replacement)
  preserved the stored IDs with no duplicate cancellation events or extra
  reset successors across 32 separate client retries under default settings.
  [Mixed History settings](frontend-start.md#reset-deduplication-during-mixed-history-rollout)
  matched Go across 48 retries. A reset created with deduplication disabled
  can yield another successor even after enabling it.
- [x] **Caller IDs after Frontend replacement.** [Separate retries](frontend-start.md#separate-signal-retries-after-frontend-replacement)
  preserved all eight runs and 24 signals across 48 client retries, including
  indexed Signal-with-Start requests.
- [ ] **Indexed Signal-with-Start without an ID.** [Handler reply loss](frontend-start.md#signal-ids-after-a-lost-frontend-handler-reply)
  produced two signals on Go and one on Rust for existing runs. Retain
  Rust duplicate protection and require caller IDs for consistent delivery.
- [x] **Update retry identity.** [Lost successful replies](frontend-start.md#update-ids-after-a-lost-committed-reply)
  reproduced five effects from three calls. After the Frontend fix, all four
  service combinations produced exactly three effects.
- [x] **Missing start IDs.** [Public conflict checks](frontend-workflow-id-policies.md#update-with-start-conflicts-with-missing-start-ids)
  matched for empty input and omitted persisted start entries across both
  Frontends, including four History replacements after lost acceptance.
- [x] **Concurrent identical retries.** [Four handoffs](frontend-workflow-id-policies.md#concurrent-retries-after-history-replacement)
  confirmed cancelling one wait left the other active through acceptance.
  Each had one durable completion and zero pending outcome waits.
- [x] **Ordinary update cancellation.** [History wait probes](frontend-workflow-id-policies.md#ordinary-update-wait-cleanup)
  observed all eight pending waits exit before handler release across the
  four Frontend and History pairings. Original and subsequent updates completed.
- [ ] **Intentional behavior difference.** For sticky queries, [live reassignment](https://github.com/auenkr/temporal-rs/actions/runs/52662797926)
  showed an old timeout clearing Go's newer binding while Rust retained it.
  Keep the [stale-reset guard](frontend-gateway-sticky-reassignment.md) and
  record acceptance of the routing difference for affected deployments.

## P1 — Qualify production dependencies where enabled

- [ ] **Providers.** [Worker configuration](frontend-config.md) used a test
  invocation provider and an existing controller. Verify actual provisioning
  and the absent-controller case. The latter timed out on Go.
  [S3](m5-frontend-s3.md) and [GCS](m5-frontend-gcs.md) fixtures leave real IAM
  unverified. Require archive publication and retrieval with deployment
  credentials, including multipart GCS without the test overlay.
- [ ] **Peer wiring, source inspection only.** Check the deployed configuration
  supplies [History streaming](../../rust/crates/temporal-frontend/src/admin_handler/stream.rs),
  [namespace replication execution](../../rust/crates/temporal-frontend/src/admin_handler/replication.rs)
  and the [scheduler client](../../rust/crates/temporal-frontend/src/workflow_handler/schedules.rs)
  where required. Missing dependencies can return Unimplemented. Confirm each
  enabled operation reaches its peer and produces its expected effect.

## P2 — Close observability gaps

- [ ] **Missing functionality documented in source.** The [namespace handler](../../rust/crates/temporal-frontend/src/namespace_handler.rs)
  records Go's namespace change wide events as unported. Compare emitted fields
  on a namespace mutation before relying on equivalent audit telemetry.
  Recheck older [interceptor and route notes](frontend.md) against current
  handlers and live traces before classifying additional missing features.
