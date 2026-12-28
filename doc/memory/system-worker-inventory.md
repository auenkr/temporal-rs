# System Worker evidence snapshot, 2026-12-28

Go pin `6f1263af4e13f70502187053004d4680d582e043`. Main `b11f702fd` and
Worker integration `485874456` expose **8 of 28** explicit SDK workflow
registration slots under scoped settings. **20 lack a corresponding service
registration** in those registries. This measures wiring only. No evidence
here establishes a drop-in replacement for the Go service.

Count production calls to `RegisterWorkflowWithOptions` beneath
`go/service/worker`. Exclude tests, mocks, replay and the two calls in
`worker.go` that delegate registration to components. Compare with
`rust/crates/temporal-worker/src/{components,global}.rs` and the startup
conditions in `temporal-server/src/services/worker.rs`. Count both batch
names once each (7/27 with aliases collapsed). Optional Go features count
even when disabled. Exclude activities, CHASM components outside that tree,
queue consumers, operational behavior and SDK runtime support. Slots differ
greatly in cost and do not yield a migration percentage.

| Go family | Slots | Rust scoped | Remaining registration or execution work |
|---|---:|---:|---|
| Per namespace | 6 | 4 | Scheduler, dummy and both batch names wired. Deployment and version workflows need production registration and full routing, drainage and eviction behavior. |
| DLQ and parent close | 2 | 2 | Dedicated evaluation namespace. Verify shared system queues and rolling upgrades. |
| Scanners | 7 | 2 | Task queue and history have guarded fixtures. Missing executions, build ID and three schedule invariant registrations. Verify repair safety separately. |
| Migration | 9 | 0 | Six classic and three sharded registrations, including their activity dependencies and durable recovery. |
| Namespace deletion | 3 | 0 | Parent, reclamation and execution deletion. Mock replay below leaves live side effects unverified. |
| Namespace restore | 1 | 0 | Verify real restore, retries and conflicts before enabling. |

## Evidence by revision

* **Main** has the scoped registries. The following later branch results
  should not be attributed to main.
* **Worker integration** `485874456` includes concurrent scoped managers
  and shutdown, election and takeover work. Its earlier `334ef0b8f` passed
  12/12 jobs in 52229791933 including four global executor pairings,
  scheduler markers and mock namespace checks. Later 52232375362 covered
  ten read-only SQL cases. Runs 52233861851 and 52235271584 exercised
  replay. Run 52237045204 at `ed453584e` covered six process takeovers
  across both directions with one lookup, protected rejection and mock
  mark. These are separate revisions. See `system-worker-integration.md`.
  In 52222810935 only the held final batch target proved first writer.
* **Separate lease branches** passed automatic per-namespace heartbeats
  (52238779872, `fc169f619`) and shutdown (52242586883, `643478831`).
  Global grouping (52241971278, `9d2046860`) exercised three queue
  instances, renewal and final shutdown snapshots on Go peers. These
  results do not establish a combined mixed-cluster rollout.
* **Deletion branches** remain disabled. Parent `afbe462a2` passed
  52245701587 with matching child commands, 14 synthetic histories replayed
  by both implementations and 41 unit tests. See `worker-delete-parent.md`.
  M6 reclamation `e11167ed2` passed 52247163788 with five mock histories.
  Combining child `df2b1f5f1` with the parent passed both replayers in
  52247779957 but failed Clippy on the pinned deprecated reuse policy.
  Follow-up `c3e6fdd00` run 52248882904 was pending at audit time.

## Remaining production work and estimate

Keep shared polling gated until workers can handle every enabled type on
each queue. Prioritize deployment workflows and migration, then safe
deletion, restore and scanner side effects. Verify namespace replication
under global configuration with all members participating, dynamic
ownership changes, old histories, upgrades, failure recovery, observability
and sustained load. No combined evidence reviewed covers these across
all persistence backends. A mock command match cannot establish deletion
safety or durable recovery after partial writes.

Rough planning range for one experienced engineer with working peer APIs
and disposable CI, in engineer-weeks, assuming reuse of existing SDK work:

* 8–16 for migration and deployment workflows with replay and activities.
* 5–10 for namespace deletion, restore and remaining scanners.
* 3–6 for shared queues, lifecycle, configuration and ownership integration.
* 4–8 for mixed upgrades, fault and backend checks and resulting fixes.

Total **20–40 engineer-weeks** for this scoped backlog, low confidence.
This is a judgment estimate without measured throughput. It excludes new
peer-service implementations, broader CHASM work and production soak time.
Re-estimate after a real deployment takeover and a restartable migration
slice expose any additional SDK or persistence dependencies.
