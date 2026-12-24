# Migration plan

Goal: any Go service (frontend, history, matching, worker) can be replaced by its Rust version in a
running cluster. Scope at the pinned commit is roughly 450k lines of non-test Go, including test
helpers and tools.

Strategy: replace one service at a time and test it against the remaining Go services.

| # | Milestone | Done when (on GitHub Actions) | Status |
|---|---|---|---|
| M0 | Workspace, protobuf codegen, CI, eval harness | Rust workspace is green; harness passes on an all-Go cluster running as four separate processes | done, see [ci-and-evals.md](ci-and-evals.md) |
| M1 | Membership (TChannel + ringpop) | A Rust node joins a Go ring; both report the same members and owners | done, see [membership.md](membership.md) |
| M2 | Config, dynamic config, RPC, errors, logging, metrics, auth | Differential tests against Go pass | todo |
| M3 | Persistence and serialization | Each side reads what the other wrote, on every supported store | in progress: SQL stores, managers and SQL visibility done; Elasticsearch and Cassandra missing, see [persistence.md](persistence.md) |
| M4 | Matching | Go cluster with Rust matching passes evals and Go functional tests | todo |
| M5 | Frontend | Same, with Rust frontend | todo |
| M6 | History, including CHASM, HSM, queues, NDC, replication | Same, with Rust history | in progress: `temporal-server` runs History alone and with Frontend and Matching for the workflows of the eval matrix; most RPCs, commands and queues are open, see [history.md](history.md) |
| M7 | Worker (system workflows) | Same, plus cross-replay of Go and Rust histories | todo |
| M8 | Tools (`tdbg`, schema tools) and full matrix | All 16 Go/Rust service combinations and mixed-version multi-cluster pass; performance compared | todo |

## Rules

- Nothing is built or tested on the development machine; use GitHub Actions only.
- Unported behaviour must fail loudly (`UNIMPLEMENTED`) and be listed here. No silent stubs.
- Skipped tests are listed here with a reason. A milestone with unexplained skips is not done.
- Each worker uses its own worktree and its own `worker/*` branch, commits in small steps and pushes
  after every commit. When behind, it merges `origin/main` into its branch: rebasing pushed commits
  would need a force-push, which is not allowed. When CI and evals are green on the branch, it
  fast-forwards `main` with `git push origin HEAD:main`.
- The main checkout is reserved for the orchestrator.

## Landing on main when main has moved

A branch needs a complete green run of its own first. If main moved after that run:

1. Merge origin/main. If anything but `Cargo.lock` or `doc/` conflicts, run everything again.
2. No new run is needed if the commits that arrived on main and the commits you are landing are
   independent: neither side changes a crate that the other side changes or depends on, directly or
   indirectly. Changes to `rust/Cargo.toml`, the toolchain, `.github/`, `evals/`, `temporal-proto` or
   `temporal-server` never count as independent. Changes under `doc/` always do. Exception: a workflow
   file that tests only one component (such as `persistence.yml`, `matching.yml`, `validation.yml` or
   `searchattribute-compat.yml`) counts as part of the crates it tests, also when it is new.
   `ci.yml`, `evals.yml`, `lock.yml` and `affected.yml` with its script stay shared.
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

Six workers run in parallel. The orchestrator checks a finished worker's CI logs, then assigns the
first item whose dependencies are met. If none is ready, split a running milestone by crate.

1. History, split between workers (see "Before the engine can start" in history.md):
   - workflow context, workflow cache, update and query registries, then engine and API handlers: M6
   - shard context and controller (`service/history/shard`), after SQL visibility: M3
   - CHASM framework (`go/chasm/*.go`) and HSM (`service/history/hsm`), after `temporal-client`: M1.
     Until this is on main, Rust cannot load runs that Go created, so nothing can be interchanged.
   - queue processing (`service/history/queues`) and the executors, after the shared startup: M2
2. History: compare mutable state with Go on generated event sequences: M6, before the engine
3. CHASM component libraries (`go/chasm/lib`), after the CHASM framework
4. M7 worker: evaluate the Rust SDK for system workflows and replay of Go histories, then port them
5. M8 tools: schema tools and `tdbg`
6. History: NDC and replication, then multi-cluster evals
7. Archivers (`go/common/archiver`)
8. Full 16-combination matrix, Go functional tests, load and failure tests, performance comparison

## Known gaps

- The shard controller uses a test engine until the history engine is ready. The Go comparison
  for task assignment and watermarks runs in `shard-compat.yml`. See [shards.md](shards.md)
  for what the comparison and ownership tests cover.

Everything from M2 onward. In addition, from M0:

- `temporal-server` implements no service. `start` does not load the configuration, and
  `render-config` and `validate-dynamic-config` fail with "not implemented".
- The two tests in `rust/crates/temporal-proto/tests/go_compat.rs` are ignored in a plain
  `cargo test` because they need files generated by Go. The CI step "Compare protobuf encodings with Go" runs them.
- Rust drops unknown protobuf fields, see [protobuf.md](protobuf.md). The persistence managers keep them
  with `Stored<T>`, see [persistence.md](persistence.md#unknown-fields). Other places still drop them.
- M3 skips in the Go persistence suites: `TestListConcreteExecutions` (Go's SQL stores do not implement it) and `TestRenameNamespaceCassandra` (Cassandra only). Suites that do not run at all are in [persistence.md](persistence.md).
- Protobuf compatibility is tested on encoded messages, not yet with gRPC calls between Go and Rust.
- Evals cover PostgreSQL only, with one process per service.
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
