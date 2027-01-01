# Core service interchangeability audit

**No entire Go server role is missing. The default Rust service set still cannot replace Go.**
All five named roles have Rust entry points. The CLI requests four by default,
including Worker. The standard Rust binary admits only [isolated batch scope](worker-isolated-startup.md). Broader Worker modes require a feature and explicit scope.
A successful build, a registered RPC, or a historical test of one configuration
cannot establish that an arbitrary mixed deployment is safe.

## Reproduction and scope

The original production tree was batch 11 `52050a59d6000f02494306739e541dd0c78eb695`.
The [pins](core-parity/pins.json) include Go `6f1263af4e13f70502187053004d4680d582e043`,
its public module version and the Rust API submodule. The current ledger also includes the CHASM fixes described below. [Baseline run 53146178546](https://github.com/auenkr/temporal-rs/actions/runs/53146178546)
at `f40adcce9748e36b1a18e969c578411e8be95a4d` generated the tables.
[Run 53146344818](https://github.com/auenkr/temporal-rs/actions/runs/53146344818)
at `302d82894c1037efcd682a442d27e06224ff9c2f` reproduced all six tables
byte for byte and verified the cited run numbers against the memory notes.
The [full artifact](https://github.com/auenkr/temporal-rs/actions/runs/53146344818/artifacts/18405215062)
has digest `sha256:c1a8a7821d84aaa84803af1b0e3f8f8648eb9be9c9634aecaa43e97cc833f054`
and 30-day retention. The checked-in tables survive artifact expiry.
These are static jobs. They start no processes from the project and run no
mixed-service tests. The CHASM follow-up below adds runtime evidence to the original ledger.

Use the manual [Core parity inventory workflow](../../.github/workflows/core-parity-inventory.yml)
on a ref containing the workflow once GitHub has registered it on the
default branch. The temporary branch push trigger was removed. The [audit](../../evals/core-parity/audit.py)
uses the checked-out submodules and downloads only the pinned public Go API
module for its generated server interfaces, checking the Go sum. It compares
method names with public Rust IDL and scans Go internal and CHASM protos,
Go handlers, service registration sites, Rust trait functions and dispatch
macros. Internal IDL is shared. Names normalize case and underscores. A
function or macro row establishes a dispatch site only. The audit does not
expand arbitrary macros, compile features, compare message fields, prove
route reachability or infer success from a method name in a test.

The `core-parity` artifact includes the baseline tables below plus
`defaults.tsv`, `worker-rust.tsv`, `storage.tsv`, `go-storage.tsv`,
`review.tsv`, `go-review.tsv` and `test-leads.tsv`. The 654 Rust and 124 Go
review lines are candidates, including comments, inline tests, deliberate
validation, defensive errors and duplicate messages. They are not counts
of missing features. Test leads are lexical matches including Go fixture
fragments, with no service or success guarantee. Inspect changed paths
before refreshing the baseline. Missing handlers, registration anchors,
service sets, public name drift, Worker counts or unreviewed RPC names
fail the job. Location-only changes are reported for review. Preserve the
method-specific evidence column when reviewing new snapshots. A dash means
no evidence selected here. Never assign an earlier trace to a new RPC.

## Process and service matrix

[Role selectors and defaults](core-parity/roles.tsv) · [Service registrations](core-parity/services.tsv) ·
[All 342 RPCs with source lines and evidence](core-parity/rpc.tsv) · [Test-only exclusions](core-parity/excluded.tsv)

The denominator is eleven application gRPC services. Shared public/internal
Frontend methods count once. Standard health and reflection, HTTP endpoints,
SDK callbacks and task queues are outside that denominator. Go registers
health and reflection in each `go/service/*/service.go`. Rust routes include
health reporters. Reflection parity remains unverified. The Worker role
runs SDK pollers and a health listener. **WorkerService.RecordHeartbeat is a
History-hosted CHASM RPC**, independent of starting the Worker process.

| Process or service | Static implementation and registration | Historical test evidence and limit |
|---|---|---|
| Frontend | Go `service/frontend/service.go:565–567`, Rust `temporal-server/src/services/frontend.rs:106–112`. Workflow 123, Operator 15, Admin 52 including the replication stream. 20 Workflow methods are embedded Go activity and Nexus handlers. | [Aggregate](frontend-trace.md) 52010946047 with Go peers, 181 paired OK statuses and [nine exact Go-limited rejections](frontend-go-limited.md). Status parity alone does not prove payload or storage equality. |
| Internal Frontend | Separate explicit role, same Rust Frontend builder in `services/mod.rs:31–36`. Neither CLI includes it by default. | [51992588533](m3-internal-frontend.md) cross-route SDK, independent restarts and TLS isolation. No independent 190-method claim. |
| History | `go/service/history/service.go:87–89` and `services/history.rs:416–440`. HistoryService 79, 41 functions and 38 macro entries. Six additional services below. | [History ledger](history-rpc-inventory.md) records traces, fixtures, forwarded effects and rejections across revisions. [52120001500](history-activity-validity.md) supersedes the old unobserved IsActivityTaskValid row. Three historical rows retain rejection-only labels. |
| Matching | `go/service/matching/service.go:70`, `services/matching.rs:116`, 44 functions in `temporal-matching/src/handler.rs`. | [51958033352](matching-trace.md) paired all 44 client status sets at the descriptor gate. See [substitution limits](matching-parity.md) for polling, partition and ownership behavior. |
| System Worker | `go/service/worker/service.go:258–288`, `services/worker.rs:82–87,554–592`. Scope and applicable feature checks precede manager readiness. | [52462119529](sdk-canary-static-sql.md) covers a specific SDK workload on 16 process combinations. It cannot establish availability of every internal Worker provider. |
| ActivityService | 10 methods, `temporal-history/src/handler/standalone.rs` | [52278145600](history-seven-routes-212820d07.md) termination with predecessor reuse and replay. |
| ConcurrencyService | 2 methods, `handler/concurrency.rs` | [Limiter persistence](concurrency.md) 51604515038. No method-level credit inferred from that scenario. |
| NamespaceReplicationService | 1 method, `handler/namespace_mutation.rs` | [52278145379](history-seven-routes-212820d07.md) pending local recovery with zero peers. |
| NexusOperationService | 6 methods, `handler/nexus.rs` | [52278145600](history-seven-routes-212820d07.md) terminate and delete, distinct from HistoryService.CancelNexusOperation. |
| SchedulerService | 9 methods, `handler/scheduler.rs` | [52278187811 and 52278192097](history-seven-routes-212820d07.md) update and matching times. |
| WorkerService | 1 method, `handler/worker_group.rs` | [52278145539](history-seven-routes-212820d07.md) durable heartbeat on both History owners. |

The original ledger mapped 320 methods to historical reports, including
44 Matching status references, 190 Frontend outcomes, 79 History rows of
varying strength and seven CHASM fixture references. The
[CHASM follow-up](chasm-method-evidence.md) in run 53149038829 covers the
remaining nine Activity, two Concurrency, four NexusOperation and seven
Scheduler methods. It found 17 direct successes and five confirmed
divergences, including a feature-gated PatchSchedule dispatch site.
[Strict comparison 53150187400](chasm-method-evidence.md) subsequently
passed the 22 cases on both owners after the five fixes.
[Run 53154498908](chasm-method-evidence.md) retained all 22 successes and
tested nine methods across graceful Go → Rust → Go and Rust → Go → Rust
History replacement. [Manual actions 53158151494](chasm-manual-actions.md)
added paused policy edits and bounded manual schedule actions across both
orders while retaining the original 22-method comparison. The ledger retains the earlier evidence and distinguishes static handler locations from observed
behavior. All 342 rows now have citations. This does not establish combined parity.

## Worker subsystem matrix

[Go registration sites](core-parity/worker-go.tsv) · [Go module list](core-parity/worker-modules.tsv)

Paths below are relative to `go/service/worker` and
`rust/crates/temporal-worker/src` unless qualified. The audit counts
**28 named workflow registration calls and 25 activity registration calls**.
One activity registration can expose several methods or queue copies.
The two batch aliases count separately. Manager delegation and the two
HelloWorld calls in `workerdeployment/replaytester` are excluded.
External modules and CHASM libraries are listed separately. A Rust family
or binding path is a review destination, never evidence of a live queue.

| Go source or module | Workflow calls | Rust counterpart and admission | Evidence and open boundary |
|---|---:|---|---|
| `common/interface.go`, `worker.go`, `pernamespaceworker.go`, resource module | 0 | `components.rs`, `global.rs`, `runtime.rs`, `per_namespace.rs`, server startup and SDK adapters | [Automatic heartbeats](system-worker-automatic-heartbeats.md), [global grouping](worker-global-host-identity.md). No unconstrained shared polling proof. |
| `batcher/fx.go` | 2 | `batcher.rs:131`, `components.rs:212`, namespace selector | [52478162903](worker-batch-public-cancel.md) explicit cancellation and [signal handoff](worker-batch-live-swap.md) with page overlays. Separate scopes. |
| `scheduler/fx.go` | 1 | `scheduler.rs`, `components.rs:168–195` | [52220751574](worker-schedule-live.md) compares StartWorkflow activity retry decisions. Full scheduler operation remains a separate claim. |
| `dummy/fx.go` | 1 | `dummy.rs:11`, `components.rs:394` | Registration found. No dedicated mixed result credited. |
| `workerdeployment/fx.go` | 2 | `deployment/workflow`, `components.rs:331–387`, scoped provider checks | [52946642361](worker-deployment-live-queues.md) four Worker/Frontend combinations for missing queues. No full controller lifecycle claim. |
| `dlq/workflow.go` | 1 | `dlq.rs`, `global.rs:263–283`, default and dedicated activities | [52550216241](worker-global-live.md) guarded live reads and rejection. [52548216031](worker-global-registration.md) registration with inert dependencies. |
| `parentclosepolicy/processor.go` | 1 | `parent_close.rs`, `global/parent_registration.rs`, parent-enabled placement | [52541632269](worker-parent-hosts.md) host turnover with Go peers. |
| `migration/fx.go` | 9 | Six classic and three sharded types in `global/migration.rs:100–109`. Scoped server reads and injected full bindings differ. | [Registration](worker-global-registration.md), [metadata reads](worker-global-live.md), [52325113436](worker-migration-catchup-cross.md) catch-up recovery. Verify actual providers on both dedicated queues and default copies. |
| `deletenamespace/fx.go` | 3 | `delete_namespace/guarded.rs:71` parent, reclaim, delete executions. `global/deletion.rs:187` supplies metadata activities. | [Guarded Go History fixture](worker-delete-family-go-history.md) uses disposable providers. Metadata registration cannot prove a complete destructive queue. |
| `restorenamespace/fx.go` | 1 | `restore_namespace.rs:95`, server `worker/restore_visibility.rs`, explicit target or discovery | [52604078326](worker-restore-startup.md) constrained startup and negative selectors. |
| `scanner/scanner.go` | 7 | `global.rs:293–315`, `global/scanners.rs:83–85`. Task queue, history, execution, build ID, overdue, stuck and unknown schedule state. | [52583256874](worker-sql-scanner-mixed.md) isolated SQL turnover, [injected retention](worker-retention-server.md). Execution inventory, build-ID proposals and invariant detection do not prove repair. |
| `replicator`, `service.go:400` | 0 | `replicator.rs`, server `worker.rs:223–251,591–592`, explicit replication selector | [Two-cluster consumer and DLQ](m8-namespace-replication.md). Queue consumer outside SDK slot count. |
| `fx.go:53–55` CHASM scheduler, callback and namespace replication | outside | `reservation.rs`, History scheduler and namespace handlers, `temporal-server/src/services/history/callback.rs` | [CHASM](chasm.md) and the route checks above. History routes alone cannot prove equivalent Worker module startup. |
| `fx.go:59` external WCI component | outside | `components/controller.rs`, `deployment/workflow/controller.rs`, guarded ECS adapter | [Loopback supervisor](worker-controller-ecs-integration.md). No stock cloud provider or live AWS claim. |

## Prioritized blockers and storage

1. **Default startup and queue completeness.** Compare `go/temporal/server.go:25–40`
   with `rust/crates/temporal-server/src/cli.rs:108,385–401`,
   `services/mod.rs:14–29` and `services/worker.rs:53–87`. Without
   `worker-batch` and a batch namespace, global evaluation namespace or
   explicit replication selector, Rust rejects the default Worker selection.
   Prove the full provider set and shutdown for each queue before admitting
   stock traffic. Keep present guards, isolation and external fencing.
2. **Storage topology.** Go `common/persistence/{sql,cassandra,visibility/store}`
   maps to Rust `temporal-persistence/src/sql`, `temporal-matching-cassandra`
   and `temporal-persistence-visibility`. SQL config accepts mysql8,
   postgres12, postgres12_pgx and sqlite. [PostgreSQL mixed evidence](sdk-canary-static-sql.md)
   does not certify all dialects. `startup/persistence.rs:46–71` limits
   Cassandra to Matching alone and rejects custom main stores and fault
   injection. `temporal-matching-cassandra/src/factory.rs:32–50` rejects
   shard, execution and queue-v2 stores. [Matching Cassandra](matching-cassandra.md)
   51945023434 and 51946305388 used PostgreSQL visibility. A whole Rust
   Cassandra cluster is blocked.
3. **Visibility, archival and startup configuration.** The default
   `temporal-persistence-visibility/src/factory.rs:84–88` rejects Elasticsearch.
   Explicit History injection in `services/history.rs:128–189` is a different
   path. Check primary and dual-store startup before claiming interchange.
   [Archive recovery](combined-archival-recovery-integration.md) and
   `temporal-persistence/src/archival/{s3,gcs}.rs` do not prove arbitrary
   cloud configuration. SQL `config.rs:65` rejects passwordCommand.
   `startup/mod.rs:357–375` rejects failpoints and OTel exporters and
   warns on pprof. No external provider was contacted by this audit.
4. **Explicit handler gaps.** Go `service/history/handler.go:2438,2779`
   looks up executors or invokes Nexus cancellation. Rust
   `temporal-history/src/handler.rs:443–462` returns unregistered or
   NOT_IMPLEMENTED after validation. Establish a supported positive Go case
   before claiming a behavioral difference. Also inspect the deferred standby
   parent check in `engine/standby.rs:15`. Frontend production
   `services/frontend/production.rs:39–75` installs an unsupported namespace
   replication delegate and empty CHASM mapper and guards global transport.
   Test those production paths separately. Preserve the nine intentionally
   Go-limited Frontend results, including TriggerWorkflowRule and
   ResendReplicationTasks. They are not missing Rust implementations.
5. **Evidence gaps.** Recheck positive, negative, persisted-state and owner
   identity assertions on one integrated revision. Retest CHASM beyond the 22 scoped cases,
   three History rejection-only entries and shared queue dependencies.
   Retain independent internal-listener, HTTP, archival, Matching partition
   and failover tests. No aggregate migration percentage follows from these
   heterogeneous results.
