# Stock temporal-system Worker prerequisites

Scope is the combined Rust tree at `a53f9a826` and Go
`6f1263af4e13f70502187053004d4680d582e043`. The [registration inventory](https://github.com/auenkr/temporal-rs/actions/runs/52476407312)
at `283d6081d` captured Go source declarations and the pinned external
Worker Controller module in artifact 18125886605. It is a source inventory,
not proof that every optional workflow ran.

## First blockers

1. The ordinary binary excludes Worker from `services::IMPLEMENTED`.
   Even with `worker-batch`, `services/worker.rs::is_enabled` needs a nonempty
   global or batch selector, or explicit namespace replication. Replication
   alone supplies no SDK queues.
2. Global construction calls `Global::isolated`. Its namespace must start
   with `evals-`, have a suffix and contain no surrounding whitespace.
   Batch excludes `temporal-*` and blank names. Combined managers require
   distinct selectors. These are intentional isolation boundaries.
3. Removing a name check would allow a partial registry to claim a shared
   task. Go routes by queue and task kind before the Worker decodes the
   workflow or activity type. An unknown type cannot safely be left for a
   different poller. There is no stock composition path on this revision.

## What must be present together

Go sources below are under `go/service/worker`. Rust registration lives in
`rust/crates/temporal-worker/src`, wired by
`rust/crates/temporal-server/src/services/worker.rs`.

| Go owner and queue | Combined Rust coverage and remaining dependency |
|---|---|
| `service.go:258`, `worker.go:46`, `common/sdk/factory.go:94` (under go/) | Go verifies system namespace metadata, starts the global manager per host with the shared system SDK client and hostname identity. Rust initializes system namespaces in common startup but puts isolated Global behind namespace allocation and a PID-based identity. Add a separate per-host lifetime, explicit metadata failure path, client identity, grouped heartbeat and startup error propagation. Keep per-namespace allocation separate. |
| `default-worker-tq` and `temporal-sys-dlq-activity-tq` | DLQ workflow and delete/read/re-enqueue activities are wired in `global.rs::queues`. Preserve default-queue compatibility copies and dedicated activity-only preemptable polling. Go `worker.go` copies dedicated activities onto the default registry during upgrades. Apply that rule to deletion and migration too. |
| `deletenamespace/fx.go:88`, default and `temporal-sys-delete-namespace-activity-tq` | Only namespace lookup, mark deleted, name generation and rename are bound by `global/deletion.rs`. The offline `delete-namespace-eval` family cannot serve real tasks. Supply DeleteNamespace, ReclaimResources and DeleteExecutions workflows, protected-namespace and Nexus validation, refresh interval, advanced visibility detection/count, namespace removal and next-page locals. Bind EnsureNoExecutionsAdvVisibilityActivity and DeleteExecutionsActivity with visibility, History, metadata, pagination, rate limits, cancellation and idempotent retries. |
| `restorenamespace/fx.go:54`, default | Normal construction passes no restore provider. Implement RefreshExecutions and CompleteRestore with the pinned paging, progress and completion semantics before registering RestoreNamespace. Explicit dependency injection is scoped to `evals-restore-*`. |
| `migration/fx.go:91`, default and `temporal-sys-migration-activity-tq` | Supply Catchup, ForceReplication and NamespaceHandover (both versions of each of the latter two), and ForceTaskQueueUserDataReplication. Normal opt-in counts bind only CountWorkflow and ShardedCountWorkflow. The 13 names in `global/migration.rs::COMMON` also need metadata, replication watermarks, waits, namespace and active-cluster updates, listing, task generation, user-data seeding, verification and lifecycle emission. Mock catch-up bindings do not supply those live dependencies. |
| `migration/fx.go:118`, `temporal-sys-migration-sharded-activity-tq` | Bind sharded parent, child and user-data workflows with local activities, plus the prefixed common set, DescribeTargetCluster and ReplicateBatch. Go separates the local-only workflow worker from the activity worker on the same queue. Rust builds a combined registry. Verify poll kinds, activity ownership, heartbeat keys and compatibility copies before sharing this queue. |
| `parentclosepolicy/processor.go` | Rust already binds the optional processor and forwarding. Verify Go's membership-address identity, concurrency, cluster routing, flag lifecycle and drain under the per-host manager. |
| `scanner/scanner.go:173` | Task-queue scanning is SQL-only and execution scanning non-SQL-only. History, build-ID scavenging and the overdue, stuck-open and unknown-state schedule scans have independent gates. Rust has guarded task-queue/history starters. The other five optional queue bindings do not supply Go's full start/retry and mutation paths. Preserve dry-run and read-only inventory checks while implementing store-specific providers. |
| `pernamespaceworker.go:470`, `temporal-sys-per-ns-tq` | Rust scopes Components to one name. Scheduler and batcher are dynamic, dummy is present. Preserve both batch aliases. Go also unconditionally registers deployment, deployment version and Worker Controller workflows. Rust deployment requires mock injection. Supply real deployment update, discovery, visibility and version activities, and register controller instance, ValidateSpec and activities. Check namespace eligibility, local multiplicity, rate reservations, refresh, cleanup and replay for all eligible namespaces. |
| `fx.go:59`, external `wci/workercomponent` at `782664acf475` | The provider joins the per-namespace group and reports Enabled=true. It registers both workflows and activities, with dynamic feature checks inside workflow execution. A controller queue constant or Frontend client alone does not satisfy this registration. |
| `service.go:380`, namespace replication | Go starts the consumer when global namespaces are enabled. Rust requires an explicit opt-in and warns about missing lifecycle and user-data event emission. Verify ring ownership, cursor recovery, retries, DLQ, cleanup, event flags and custom handlers before enabling on every host. This is distinct from migration workflows. |

## Negative startup evidence

[Guard run 52476177183](https://github.com/auenkr/temporal-rs/actions/runs/52476177183)
at `b23338f4b` passed seven process checks with `worker-batch` compiled in
(artifact 18125908450). The existing general negative suite covers the
unimplemented default service. This job exercises the opt-in binary against
empty PostgreSQL 17.5 schemas without running a peer or a production queue.

| Selector combination | Required rejection |
|---|---|
| Empty global and batch, replication false, migration counts on | Worker not implemented |
| Global temporal-system alone, with scanner, or with a distinct safe batch | Dedicated evals namespace required in all three cases |
| Batch temporal-system alone or with a distinct safe global | Non-system batch namespace required in both cases |
| Identical global and batch eval namespace | Distinct namespaces required |

The harness requires exit 1, an exact diagnostic line and no server start
marker. Timeout, another error, or a successful process all fail the job.
The empty baseline and each post-exit read showed zero rows in
`cluster_membership`, `namespaces`, `task_queues`, `task_queues_v2`,
`tasks`, `executions` and `current_chasm_executions`. This measures final
state in those tables. Cluster metadata preparation can occur before the
guard. In `startup/running.rs`, service construction precedes listener
binding. System namespace initialization occurs later in `Server::start`.

## Bounded implementation order

1. Build an offline manifest of workflow, local activity and remote activity
   names per queue and poll kind. Require exact matches with the pinned
   providers, including aliases and compatibility copies. Delete one binding
   at a time in a fixture and require construction to fail before polling.
2. Implement one provider family at a time in isolated namespaces. Start
   with read-only inputs, then paired disposable state transitions with
   cancellation, lost replies and replay. Keep remote-cluster operations
   on controlled fakes until separately authorized and verified.
3. Exercise a dedicated per-host manager with two disposable hosts and
   independent namespace ownership. Verify startup errors, registration,
   membership churn, health and draining. Rust `runtime.rs::run_with_ready`
   currently acknowledges listener registration before ownership. Go also
   registers gRPC reflection. A health response alone proves no poll coverage.
4. Require same-queue Go ↔ Rust handoff for each registered family under
   mixed peers, including an outstanding task and a retry. The existing
   [turnover checks](https://github.com/auenkr/temporal-rs/actions/runs/52471439464) cover leases. Cross-language
   same-namespace checks use an overlay. They do not prove stock execution.
   Keep production selection and the existing isolation guards unchanged.
