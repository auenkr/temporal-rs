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

## Paired verification on December 30, 2026

[Run 52667068463](https://github.com/auenkr/temporal-rs/actions/runs/52667068463) passed resize_bounds at `f36dfbc7b`. The producer skipped its single-peer test. Both peers verified `provision.tar` SHA-256 `1e2b1b23da1ef96c7a0df6307af67243241af63b2ce2d9ea76f60364d1d4cbea` before extraction. Their downloaded provision.sha256 manifests matched byte for byte across four executables and nine evidence files. The rollback patch remained present and both formatting patches were empty.

| Job | Queue | Execution | Artifact transfer step | Live test including schema |
| --- | ---: | ---: | --- | ---: |
| [Producer](https://github.com/auenkr/temporal-rs/actions/runs/52667068463/job/162989122405) | 6m29s | 6m39s | 11s upload | Skipped |
| [Go](https://github.com/auenkr/temporal-rs/actions/runs/52667068463/job/162994983971) | 6m21s | 5m59s | 3s download | 5m31s |
| [Mixed](https://github.com/auenkr/temporal-rs/actions/runs/52667068463/job/162994984055) | 12m07s | 5m55s | 3s download | 5m31s |

Queue uses job creation to start. Execution uses start to completion and includes transfer. The 31m12s elapsed time includes 18m36s of critical-path queueing, 12m34s of producer and mixed execution and two seconds of orchestration. All three jobs consumed 18m33s of runner time combined. Packaging took 1s. Transfer steps for the 170,344,988-byte [build artifact](https://github.com/auenkr/temporal-rs/actions/runs/52667068463/artifacts/18206907582) totaled 17s across jobs, excluding packaging, checks and peer results uploads. Verification took about 0.8s each by log timestamps.

[Go evidence](https://github.com/auenkr/temporal-rs/actions/runs/52667068463/artifacts/18207621578) and [mixed evidence](https://github.com/auenkr/temporal-rs/actions/runs/52667068463/artifacts/18208245649) show distinct run IDs, two rejected stale retries with zero stale writes per peer, six dual replays each and identical effects of 1→3, 4→2 and 4→2. All three updates validated successfully at two polls. The mixed case exercised both replacement directions. This confirms paired reuse. Single-peer execution and controlled before/after savings remain unmeasured.
