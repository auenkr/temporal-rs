# Controller build reuse audit

Reviewed the workflows at `11af3ab7b` on `wip/dec30-resize-bounds` using source and retained job metadata. No reuse experiment was run.

## First opportunity

In [deployment-provision-live.yml](../../.github/workflows/deployment-provision-live.yml#L53), resize_bounds, resize_recovery and resize_drift select two jobs. Other selections run once. The mixed and Go jobs differ at runtime through RESIZE_PEERS in [goControl](../../evals/worker/testdata/controller_resize_test.go#L94). Both need Rust for bootstrap and replay. Both prepare the same six Go fixture files and repeat these four targets.

| Output | Build inputs | Compatible reuse |
| --- | --- | --- |
| bin/provision.test | evals/cmd/evals with the six copied tests, go test -mod=mod -c, runner default CGO | Same prepared controller harness only |
| rust/target/debug/examples/provision_live | Fixture copied into examples, locked temporal-worker dev build with sdk, debug info and incremental compilation disabled | Both peers, including the Go control |
| bin/temporal-server-go | Pinned Go with rollback fault inserted in workerdeployment/activities.go, CGO_ENABLED=0 | Identically patched provisioning runs only |
| bin/temporal-sql-tool | CGO_ENABLED=0, built in the modified Go checkout | Both peers. Prefer a clean build before mutation for wider reuse |

[Run 52661715318](https://github.com/auenkr/temporal-rs/actions/runs/52661715318) at `ec68c96ff` used a temporary branch trigger for this two-peer case. Times in seconds come from retained step start and completion timestamps.

| Job | Go harness and vectors | Rust cache restore | Rust setup, tests, example and Clippy | Go tools and schema | Live test and assertions |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Mixed](https://github.com/auenkr/temporal-rs/actions/runs/52661715318/job/162971418819) | 49 | 9 | 312 | 14 | 331 |
| [Go](https://github.com/auenkr/temporal-rs/actions/runs/52661715318/job/162971419107) | 64 | 21 | 257 | 17 | 331 |

Steps 5, 7 and 8 totaled 375 and 338 seconds respectively. One copy is an upper bound on avoidable work for those steps. Schema setup remains per peer, and artifact transfer has a cost. The two 331-second executions provide separate evidence. Cargo test filters can already reuse compiled targets within a job. These timings do not count compiler invocations or predict wall-clock savings.

## Suggested split

1. For two-peer runs, prepare once at the workflow SHA. Preserve input exclusions and the Go pin check. Build the Go harness **before** applying the rollback fault. Generate the selected Go vectors before the matching ignored Rust test. Keep formatting diffs, library tests, Clippy and fault-patch verification in the producer. Preserve test filters. The single-peer path has no matrix duplication to remove.
2. Package the four executables, revision files, formatting and fault patches, selected bounds JSON and manifest. Preserve executable bits with a tar archive. Record source and submodule SHAs, prepared source and patch hashes, toolchains, OS/architecture, CGO per target, Cargo profile, features, lockfiles and binary checksums. Use the same run and trusted producer, verify inputs and checksums before execution, and reject missing or incompatible variants. Existing result uploads contain evidence only. Dependency caches alone do not transfer these outputs.
3. Keep isolated PostgreSQL services, primary and visibility schema setup per peer, disposable namespaces, separate writable RESULTS directories, timeouts, worker kills, replay and all existing log and receipt checks. Restore binaries at the paths specified by the workflow. Retain provision-live and provision-go separately, including the producer evidence. Keep live histories, provider files and database state out of the build bundle.

## Other workflows and exclusions

| Workflows under .github/workflows | Compatibility boundary |
| --- | --- |
| deployment-live, deployment-provider, worker-compat | Candidates for a clean CGO-disabled Go server and SQL tool with matching inputs. Test overlays or copied fixture sets differ. The provider already builds once before its case loop. Live and compat both request the SDK scheduler example. Verify resolved features and profiles before sharing. |
| deployment-provider, worker-compat, deployment-live | Provider and compat request a dev worker-batch server. Compare provider rustfmt changes, debug settings and resolved inputs first. Live conditionally requests a default-feature server. Keep that separate. |
| [deployment-dispatch](../../.github/workflows/deployment-dispatch.yml#L55) | The matrix contains only Rust. Go receives a non-test deployment_backlog.go before server compilation. Rust injects read probes, mock deployment starts and restore dispatch. Keep both servers isolated even when the Cargo feature name matches. Keep lifecycle.test and the read oracle separate. |
| [worker-compat](../../.github/workflows/worker-compat.yml#L144) | Repeated drainage.json selectors could use one overlay-specific test binary with fresh processes, equivalent working directory, flags and timeouts. paused.json adds another fixture. Other overlays and the registration package need their own binaries. |
| deployment-parent, deployment-batch, deployment-provision, m7-worker-consolidated, deployment-version | Compare formatted Go injections and tags disable_grpc_modules,test_dep before sharing command oracles. Version alone uses a different file layout. Rust exposes eager and reserve in the checkout. Reuse only identical patched integration-test targets with independent selectors and output directories. Keep these separate from live and stock builds. |
| [evals](../../.github/workflows/evals.yml#L315) | Go server overlays for tracing, scheduler, Frontend, Nexus and transport faults require distinct identities. Release Rust servers, scenario features and other SDK examples cannot replace the dev provisioning example. |

The provisioning fault is compiled even when the selected scenario never takes the rollback branch. Moving that patch behind a selector or using a clean server for a subset changes the tested binary and needs separate validation. No workflow or activation changes are part of this audit.

## Implementation on wip/dec30-provision-reuse

The [manual provisioning workflow](../../.github/workflows/deployment-provision-live.yml) now uses the lifecycle job as the sole builder. For resize_bounds, resize_recovery or resize_drift it skips the producer database and publishes a two-day `provision-rollback-<run>-<attempt>` archive. Other selections retain the in-place build, schema setup, live test and provision-live upload without a binary transfer. The private Go fault remains after harness compilation and before server and SQL compilation. No stock workflow consumes these executables.

The paired jobs download by the producer's exact artifact name from the same run. They check the archive against the producer job's SHA-256 output before extraction, then verify the four binaries, evidence, Go module files, Cargo lockfile, checkout and submodule revisions, platform, executable bits and fault marker. The archive preserves workspace-relative executable paths. The peer checkouts supply the schema and setup script. The fixture uses the runtime peer selector only for the live test. Both peers retain the same assertions, isolated PostgreSQL services and distinct provision-live and provision-go results. A failed paired build uploads available diagnostics as provision-build-failure. A missing or expired bundle requires rebuilding the producer.

No dispatch was requested for this change. The earlier timings predate the split. On the first authorized paired run, compare the two provision.sha256 files and inspect independent live logs, histories and receipts. Check a single-peer selection separately for no binary transfer. Artifact overhead and elapsed savings are unmeasured.
