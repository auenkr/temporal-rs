# Migration plan

Goal: any Go service (frontend, history, matching, worker) can be replaced by its Rust version in a
running cluster. Scope at the pinned commit is roughly 450k lines of non-test Go, including test
helpers and tools.

Strategy: replace one service at a time and test it against the remaining Go services.

Status on 2026-12-29, at `4c4ff3482`. That commit is about 1,200 commits ahead of `main`. "Works" means that
the evals or the named comparison passed on GitHub Actions. It does not mean full parity.

| # | Milestone | Done when (on GitHub Actions) | Status |
|---|---|---|---|
| M0 | Workspace, protobuf codegen, CI, eval harness | Rust workspace is green; harness passes on an all-Go cluster running as four separate processes | done, see [ci-and-evals.md](ci-and-evals.md) |
| M1 | Membership (TChannel + ringpop) | A Rust node joins a Go ring; both report the same members and owners | done, see [membership.md](membership.md) |
| M2 | Config, dynamic config, RPC, errors, logging, metrics, auth | Differential tests against Go pass | in use by all Rust services; the evals require identical `render-config` output. Open: metrics that History does not emit yet. See [common.md](common.md) |
| M3 | Persistence and serialization | Each side reads what the other wrote, on every supported store | SQL stores, managers and SQL visibility done. Elasticsearch only on `wip/m3-elasticsearch`, Cassandra only for a server that runs nothing but Matching ([matching-cassandra.md](matching-cassandra.md)); the other services refuse it at start. See [persistence.md](persistence.md) |
| M4 | Matching | Go cluster with Rust matching passes evals and Go functional tests | evals pass. Open: Go functional tests, sustained throttling, live metrics. See [matching-parity.md](matching-parity.md) |
| M5 | Frontend | Same, with Rust frontend | evals pass; the last inventory has paired outcomes for all 190 methods, 181 of them OK. Open: Go functional tests, namespace DLQ merge difference. See [frontend-trace.md](frontend-trace.md) |
| M6 | History, including CHASM, HSM, queues, NDC, replication | Same, with Rust history | evals pass; 70 of 79 methods have paired successes in the strict join and seven more were captured separately. Open: the `NotPorted` paths below. See [dec29-combined-history.md](dec29-combined-history.md) |
| M7 | Worker (system workflows) | Same, plus cross-replay of Go and Rust histories | **not usable in production**: the server does not register it. Only an isolated namespace Worker works, behind the feature `worker-batch`. A parent-close-only harness also processed real system signals ([run](https://github.com/auenkr/temporal-rs/actions/runs/52548328671)). See [system-worker-inventory.md](system-worker-inventory.md) |
| M8 | Tools (`tdbg`, schema tools) and full matrix | All 16 Go/Rust service combinations and mixed-version multi-cluster pass; performance compared | all 16 combinations pass with the isolated Worker on PostgreSQL. Open: `tdbg` and schema tools (not started), multi-cluster as a regular check, load and performance comparison |

## Blockers, most important first

1. **Work does not reach `main`.** Lanes start from different `wip/` commits and conflict later: on 2026-12-29
   test merges of single branches into `4c4ff3482` gave up to 57 conflicts. See "Landing" below. The user
   decides on the first landing; nobody lands the checkpoint without that decision.
2. **The Rust Worker cannot replace the Go Worker.** A Worker that polls a shared system queue must handle
   every type registered there. Order: deployment workflows, migration activities, namespace deletion and
   restore, scanners, namespace replication. Then add Worker to `IMPLEMENTED`.
3. **Rust has 221 places that return `NotPorted`**, 62 lines of them in `engine/replication*` (counted at
   `4c4ff3482` in `d4e6b3707`; the plain search finds 234 lines including helpers). Search with
   `grep -rn 'NotPorted(' rust/crates --include=*.rs`. Most are in `engine/replication*`,
   `engine/standalone.rs`, and `workflow/mutable_state/{scheduler,standalone,callbacks}.rs`. Go first through those
   that a Go peer or an SDK can reach with default settings, then those that need a second cluster. Some may
   be unreachable or match a Go error: write that down instead of porting them.
4. **Cassandra beyond Matching, and Elasticsearch.** Undecided: the user has been asked whether the first version needs them.
   Until then no worker starts on them. `wip/m3-elasticsearch` is about 2,000 commits behind `main`, so
   port its 11 commits to the current code instead of merging it.
5. **Not measured yet:** Go's functional tests against Rust services, load, long soak runs, performance.

## Rules

- Nothing is built or tested on the development machine; use GitHub Actions only.
- Unported behaviour must fail loudly (`UNIMPLEMENTED`) and be listed here. No silent stubs.
- Skipped tests are listed here with a reason. A milestone with unexplained skips is not done.
- Each worker uses its own worktree and its own `worker/*` branch, commits in small steps and pushes
  after every commit. When behind, it merges `origin/main` into its branch: rebasing pushed commits
  would need a force-push, which is not allowed. When CI and evals are green on the branch, it
  fast-forwards `main` with `git push origin HEAD:main`. **On hold: until the user has decided on the
  checkpoint and the landing proposal below, nobody pushes to `main`.**
- The main checkout is reserved for the orchestrator.

## Landing

**Proposal, not yet approved by the user.** `main` is the only base. Small and frequent landings replace the
large combined branches.

- Start each lane from `origin/main`, or from the current checkpoint `4c4ff3482` until that has landed.
- Land a lane as soon as it is green, at the latest after two days or about 30 commits. If it is not
  finished, land the finished part with the rest failing loudly.
- One integration branch at a time. A new one starts only after the previous one is on `main` or abandoned.
- Before new work on a file that another lane changes, land one of the two first.
- Merge main into a lane every day. Do not import old `wip/` branches wholesale: take the commits you need.
- `ci.yml`, `evals.yml`, `evals-matrix.yml`, `evals/scripts/production-matrix.sh` and this file have one owner at
  a time, named by the orchestrator. The branches `wip/dec29-child-idle-reload`, `-child-second-ack`,
  `-child-cleanup-bounds`, `-6d9c48-exit` and `-6d9c48-sql-report` have old changes to them. Leave those out.
- Notes for the checkpoint and its follow-ups: `doc/memory/dec29-landing-risks.md` on `wip/dec29-landing-worker`.

### When main has moved

A branch needs a complete green run of its own first. If main moved after that run:

1. Merge origin/main. If anything but `Cargo.lock` or `doc/` conflicts, run everything again.
2. No new run is needed if the commits that arrived on main and the commits you are landing are
   independent: neither side changes a crate that the other side changes or depends on, directly or
   indirectly. Changes to `rust/Cargo.toml`, the toolchain, `.github/`, `evals/`, `temporal-proto` or
   `temporal-server` never count as independent. Changes under `doc/` always do. Exception: a workflow
   file that tests only one component (such as `persistence.yml`, `matching.yml`, `validation.yml` or
   `searchattribute-compat.yml`) counts as part of the crates it tests, also when it is new.
   `ci.yml`, `evals.yml`, `evals-matrix.yml`, `lock.yml` and `affected.yml` with its script stay shared.
3. If `Cargo.lock` conflicts or changes, let the lock workflow regenerate it. If the two sides are
   independent (rule 2) and the new lock file only adds packages compared with main, land as soon as
   the lock workflow is green; the run on main checks the build. If it changes the version of a package
   that main already has, wait for a CI build.
4. After landing, watch the run on main. If it is red because of your landing, revert or fix it at once,
   before other work. Nobody lands on a red main except to fix it.
5. Branches that change `temporal-common`, `temporal-config` or `temporal-dynamicconfig` make almost
   everyone run again. Collect such changes, and land them after the component branches that already
   have a final run in progress. Do not add commits to a branch while its final run is in progress;
   put new work on another branch.

## Ownership of shared Go packages

Ask the orchestrator before porting a shared package that is not listed here. Until a package is on
main, use a small private stand-in marked `TODO(shared)` with the name of its replacement.

| Go package | Owner | Crate |
|---|---|---|
| `common/membership` | M1 | `temporal-membership`, `temporal-tchannel` |
| `common/config`, `common/dynamicconfig` | M2 | `temporal-config`, `temporal-dynamicconfig` |
| `common/{quotas,tqid,cache,locks,headers,tasktoken,payload,failure,authorization,serviceerror,metrics,log,backoff,clock}` | M2 | `temporal-common` |
| `common/rpc` | M2 | `temporal-rpc` |
| `common/persistence` with `visibility/manager`, version histories, serialization | M3 | `temporal-persistence*` |
| `common/namespace` with `nsregistry`, `common/cluster` | M5 | `temporal-namespace` |
| `common/worker_versioning` | M4 | `temporal-worker-versioning` |
| `common/streambatcher` | M4 | `temporal-streambatcher` |
| `common/searchattribute` with `sadefs` | M1, after membership | `temporal-searchattribute` |
| `chasm` framework, `service/history/hsm` | M1, after `temporal-client` | `temporal-chasm` |
| `common/persistence/transitionhistory` | M6 | `temporal-chasm` |
| `common/checksum` | M6 | `temporal-history` |
| `common/{links,callbacks,priorities}`, defaults of `common/enums`, request and time-skipping validation of `chasm/lib/workflow` | M5 | `temporal-validation` |
| `common/nexus` with `nexusrpc` | M5 | `temporal-nexus` |
| `client` (`go/client`: routed history, matching, frontend, admin and operator clients) | M1, after search attributes | `temporal-client` |

Calls between services: callers hold `Arc<dyn HistoryService>` or `Arc<dyn MatchingService>`, the server
traits that `temporal-proto` generates. The routed clients in `temporal-client` implement them. A crate may
keep a smaller trait of its own, with one adapter from the generated trait.

## Work queue

The user sets the number of workers. The orchestrator checks a finished worker's CI logs, then assigns the
first item whose dependencies are met.

1. Land the checkpoint, once the user has chosen it, and then its follow-ups one by one.
2. Worker: the families of blocker 2, in that order. One lane per family, as they share no workflow code.
3. History: the `NotPorted` paths of blocker 3 that are reachable with default settings.
4. History: replication paths, together with a multi-cluster eval that runs regularly.
5. Go functional tests (`go/tests`) against each Rust service.
6. `tdbg` and the schema tools. The Go tools work against Rust services meanwhile, as in the evals.
7. Load, soak and performance comparison.
8. Cassandra and Elasticsearch, if the user wants them.

## Known gaps

- `temporal-server` registers Frontend, internal Frontend, History and Matching. Starting the worker service
  fails with "not implemented" unless the server is built with `worker-batch` and that mode is turned on.
- The full evals cover PostgreSQL only, with one process per service. Of the focused scenarios in `evals.yml`,
  `build_sql` and `build_mysql` also run on MySQL.
- Namespace DLQ: after a merge by Go or a purge by either side, refilled messages with recycled IDs are hidden from every
  reader. Go alone does this too. See [m5-frontend-admin-dlq.md](m5-frontend-admin-dlq.md).
- Early activity retry timing differs in some runs and is under investigation in both implementations.
- `rust/crates/temporal-proto/tests/go_compat.rs` is ignored in a plain `cargo test` because it needs files
  generated by Go. The CI step "Compare protobuf encodings with Go" runs it.
- Rust drops unknown protobuf fields, see [protobuf.md](protobuf.md). The persistence managers keep them
  with `Stored<T>`, see [persistence.md](persistence.md#unknown-fields). Other places still drop them.
- M3 skips in the Go persistence suites: `TestListConcreteExecutions` (Go's SQL stores do not implement it) and `TestRenameNamespaceCassandra` (Cassandra only). Suites that do not run at all are in [persistence.md](persistence.md).
- `temporal-namespace` always polls. The watch mode of Go's registry (`WatchNamespaces`) is not ported.
  Behavior is the same as Go today: `metadataManagerImpl.WatchNamespaces`
  (`go/common/persistence/metadata_manager.go:265`) always returns `ErrWatchNotSupported`, so Go polls too.

From M1, details in [membership.md](membership.md#rust-crates):

- Not ported: the static hosts monitor, the gRPC resolver, and building the membership and TLS settings
  from Temporal's configuration (M2); the `cluster_membership` store and cluster id lookup (M3).
- The tests in `rust/crates/temporal-membership/tests/interop.rs` are ignored in a plain `cargo test` because
  they need Go binaries and network namespaces. `membership-interop.yml` runs them.

From `temporal-searchattribute`, details in [searchattribute.md](searchattribute.md):

- The adapter from the cluster metadata manager to `ClusterMetadataStore` is missing. The manager is on main.
- `tests/go_compat.rs` is ignored in a plain `cargo test`. `searchattribute-compat.yml` runs it.

From `temporal-client`, details in [client.md](client.md):

- `tests/interop.rs` is ignored in a plain `cargo test`. `client-interop.yml` runs it.
- Tested with one cluster only. Clients of remote clusters wait for the multi-cluster evals.

Nexus differential exception: a literal JSON null 201 response panics in the Go oracle (see chasm.md). The comparison covers a null token instead.

Callback comparisons cover HTTP Nexus registration at workflow start,
successful workflow completion, and persisted retries across History owners.
Later attachment, legacy HSM creation, and non-successful completion delivery
remain open. See chasm.md for mixed-service verification.
