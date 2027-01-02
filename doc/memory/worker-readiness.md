# Normal-build service admission and system Worker registration

Snapshot of origin/main `5e5ea49fb3b8c963f22f9fffcfe6baee5c077484`, Go
`6f1263af4e13f70502187053004d4680d582e043`. The legacy ramp addition below is
branch-only. The [Actions workflow](../../.github/workflows/worker-readiness.yml)
regenerates the [core inventory](../../evals/core-parity/audit.py) in scratch
space, checks the three Worker and role inputs, then runs the
[separate audit](../../evals/worker-readiness/audit.py) twice. Compare the
two output directories byte for byte. Removing the protobuf batch alias in
the runner checkout must fail the second check of that name. The artifact
records the exact repository and submodule pins. Compare TSVs across runs
and expect the repository SHA in pins.json to change between commits.

## Five service roles

Production-enabled means the ordinary binary admits the role through
[IMPLEMENTED](../../rust/crates/temporal-server/src/services/mod.rs#L14).
Scoped requires explicit isolated selection even in that build. Eval-only
covers code requiring a special build, injected registry or test harness.
Stubbed identifies a concrete fallback or rejection. Untested means no
evidence is credited for the stated combined scenario. These last two
labels apply to paths inside a role. Historical evidence spans revisions.

| Role | Normal build | Evidence and boundary |
|---|---|---|
| Frontend | Production-enabled, default | [Public traces](frontend-trace.md) cover 190 methods with different outcomes. [Production](../../rust/crates/temporal-server/src/services/frontend/production.rs#L39) wires a stubbed namespace replication delegate, no CHASM mapper and legacy-only global transport. |
| Internal Frontend | Production-enabled, explicit | [Separate TLS and restart evidence](m3-internal-frontend.md) covers internal routing. It shares the Frontend builder and its limitations. Independent full API coverage remains untested here. |
| History | Production-enabled, default | [RPC ledger](history-rpc-inventory.md) and [CHASM cases](chasm-method-evidence.md). [Remote method lookup and Nexus cancel](../../rust/crates/temporal-history/src/handler.rs#L446) return fixed failures after validation. Establish supported positive Go inputs before claiming divergence. |
| Matching | Production-enabled, default | [44 status comparisons](matching-trace.md) and [substitution checks](matching-parity.md). Unrestricted mixed partition movement across every storage topology remains untested. |
| Worker | Scoped, requested by default | [CLI](../../rust/crates/temporal-server/src/cli.rs#L385) rejects an unselected Worker. [Standard startup](../../rust/crates/temporal-server/src/services/worker/isolated.rs#L27) checks distinct evals-UUID scopes, optional single ID pin, loopback membership and isolated SQL. [Replacement evidence](worker-isolated-startup.md) includes killed owners and missing heartbeats. |

Thus even matching CLI default lists cannot ensure ordinary all-role startup.
The [current storage guard](../../rust/crates/temporal-server/src/startup/persistence.rs#L71)
accepts more Cassandra combinations than the older Matching-only snapshot.
It still rejects unverified role combinations and configurations. This audit
does not certify any backend or change storage ownership.

## Worker findings in priority order

1. **P0, stock queue admission.** Zero of the 28 in-tree workflow slots have
   unrestricted default Worker admission. Four have standard scoped bindings
   in [Components](../../rust/crates/temporal-worker/src/components.rs#L269).
   Both batch aliases and the scheduler depend on namespace flags. Dummy is
   unconditional within that namespace. Dedicated mixed sentinel behavior
   is untested here. The other 24 have evaluation paths. Keep shared polling
   closed until all enabled providers on each queue, their compatibility
   copies, membership transfer, crash recovery and shutdown work together.
2. **P1, deployment and global providers.** Both deployment workflows exist.
   The two activity struct registrations at [fx.go](../../go/service/worker/workerdeployment/fx.go#L153)
   hide 11 parent and eight version methods. Across the different Rust
   registries, 18 had named counterparts on main. The missing legacy method
   is covered below. [Routing](worker-deployment-live-queues.md), [mock starts](worker-deployment-components.md)
   and [scaling](worker-deployment-scaling.md) run under different conditions.
   No single registry has demonstrated the complete lifecycle. DLQ and parent
   close each have one scoped feature-build workflow. Preserve dedicated
   queue placement and forwarding guards. See [DLQ](worker-global-live.md)
   and [parent turnover](worker-parent-hosts.md).
3. **P2, provider composition.** [Migration](worker-global-registration.md)
   has six default and three sharded workflows in full injected mode.
   Read-only registries omit them. [Restore](worker-restore-startup.md)
   needs a target or discovery and refresh/completion dependencies. The
   [three deletion workflows](worker-delete-family-go-history.md) have
   guarded fixtures. Metadata alone cannot complete deletion. [Seven scanners](worker-scanner-registration.md)
   have guarded registrations with different write and repair limits.
   These owners and replication consumers are unchanged.
4. **P2, external controller.** Go's external module at `782664acf475`
   registers two additional workflows and a struct at
   `wci/workercomponent/component.go` lines 59, 69 and 70. The [private
   cleanup and validation registry](../../rust/crates/temporal-worker/src/components/controller.rs#L58)
   and [controller tests](worker-deployment-rust-controller.md) cover subsets.
   Live provider operation remains untested by this comparison. CHASM
   modules, manager delegation and non-SDK consumers are outside the 28.

The worker TSV resolves each Go Name option to a string and checks its
reviewed Rust declaration and binding location. It separately lists 25
activity registration calls. The deployment TSV expands both receivers,
including the legacy method. Other struct calls may expose many methods.
Source anchors and family-level evidence do not prove complete runtime
dispatch. The roles, boundaries and controller TSVs record the other
reviewed paths. The shared ledgers stay unchanged. Initial [source capture](https://github.com/auenkr/temporal-rs/actions/runs/53256169184)
found existing drift in services.tsv starting on line 2. The new audit
uses current source for service selectors and avoids depending on those
historical service line numbers.

## Legacy unversioned ramp

[Go](../../go/service/worker/workerdeployment/activities.go#L50) retains
`SyncUnversionedRamp` on its activity struct. Current [Rust ramp commands](../../rust/crates/temporal-worker/src/deployment/workflow/parent/ramp.rs#L83)
use a separate grouped protocol. A previously scheduled legacy task needs
the old name and one write per queue type. The [private Rust registry](../../rust/crates/temporal-worker/src/deployment/workflow/legacy_ramp.rs)
is available only in tests or with `legacy-ramp-eval`, with fixed fixture
namespace, queue, workflow type and synthetic namespace ID. No server
selector, production registry, workflow command or polling changes.

The [Go SDK fixture](../../evals/worker-readiness/ramp_test.go.inc) dispatches
by name against fake description and Matching clients. [Rust](../../rust/crates/temporal-worker/src/deployment/workflow/legacy_ramp/tests.rs)
consumes those binary protobufs and compares decoded requests independent
of goroutine order, maximum user-data versions, omitted fields and error
messages. Cases cover set, clear, no queues, lookup failure and a failed
write alongside successful writes. Separate guards reject wrong scope and
pre-cancelled work. No live history takeover, transport retries, real
Matching mutation, provider calls or mixed ownership are exercised.

## GitHub Actions evidence

[Initial inventory](https://github.com/auenkr/temporal-rs/actions/runs/53256475302)
passed at `e2f4d619ff4ff8b5e58e07e4d04daf2309647520`. The [first ramp comparison](https://github.com/auenkr/temporal-rs/actions/runs/53256813416)
passed at `995ca34efcb5fd8576a30aec8ba7d2eaae567978`. The [expanded run](https://github.com/auenkr/temporal-rs/actions/runs/53257060167)
passed both jobs at `de649aabc96ef31481c0a550f4158089d1e13fd2`.
The [inventory](https://github.com/auenkr/temporal-rs/actions/runs/53257060167/artifacts/18449794213)
reproduced byte for byte, rejected the missing batch alias and checked all
19 deployment methods. The Worker table SHA-256 stayed
`8569209546ab22a5d271862b5eb7cba82894ce508600bd2903412e882e9dfc22`
from the initial inventory through the expanded run.

The [vectors and runner formatting patch](https://github.com/auenkr/temporal-rs/actions/runs/53257060167/artifacts/18450167009)
cover five passing Go cases, two passing Rust tests and library Clippy with
warnings denied. Set, clear and failed write each issued three synthetic
Matching calls. Empty and failed lookup issued zero. The follow-up applies
the Rust formatting used before the runner tests, shifting the legacy name
reference by two lines in subsequent deployment reports. No local build,
formatter or tests ran.
