# Matching and restore build reuse

Static audit of `.github/workflows` at `488f5b5d5`. No dispatch, timing estimate or binary-equivalence claim. The two V1 replacement runs (52658777720 and 52662243604) are evidence for behavior, not a source of reusable executables. `worker-restore-live.yml` uploads `results`, not `bin` or `rust/target`.

## First reuse opportunity

`worker-restore-live.yml` already builds once **per invocation**, before the successor loop. Each of `matching-replace` and `rust-matching-replace` runs Go and Rust successors against newly initialized active and standby databases. There is no per-successor compilation to remove. Running both predecessor choices separately at one revision repeats three build commands that have the same source transformations:

| Product | Replacement pair at identical inputs | Boundary |
| --- | --- | --- |
| `bin/temporal-server-go` | One lag-instrumented `CGO_ENABLED=0` server | Both use the parked Operator queue, receiver request/success/error probes, held standby registry, isolated Worker, barrier and retry logging. Not a stock Go server. |
| `rust/target/debug/temporal-server` | One locked dev `worker-batch` server, dev debug and incremental off | Both inject the visibility page barrier and retry trace. Unchanged `worker.rs` and `global.rs` do not establish a clean binary. |
| `bin/temporal-sql-tool` | One `CGO_ENABLED=0` tool | Prefer building from the pristine pinned Go tree before instrumentation. Check dependency inputs before substituting for the current post-patch build, especially the registry change. |
| `bin/lifecycle.test` | **Two variants today** | Both copy transport and local tests and inject the standby cache environment. Only the Go predecessor rewrites `cmd/evals/global_restore.go` to launch `matching-original` separately. `RESTORE_RUST_MATCHING_FIRST` selects this at build time. Renaming a shared test binary would silently lose the distinction. |

For a paired manual run, build the servers once, then build each launcher from a fresh evals tree with its own `lag-launch.patch`. Alternatively move predecessor selection to a tested runtime branch before sharing the launcher. Keep the existing standalone choices. Use separate results roots keyed by predecessor **and** successor, fresh databases, process teardown, PID/executable gates, ack samples, stale polls and fresh-traffic checks for each arm. Two parallel successor-loop jobs avoid assuming four arms fit the existing 50-minute job. Do not share live clusters or treat a passed predecessor as evidence for the other.

## Other consumers and exclusions

- `lag-takeover`, `lag-effects`, `lag-drain`, `lag-ack` and `peer-lag` use the same lag/outage server edits as the replacement pair. Their side lists and assertions differ. Group by resulting source identity, not by the common `transport` label. Exclusion-only probes lack the registry hold. Ring and mixed transfer modify ownership diagnostics or registration. Routing, shared and compete inject providers, placement checks or activity concurrency controls. Keep these out of stock pools.
- In the live workflow `startup` and `startup-routing` check clean Rust and Go service sources. `startup-remote` and `peer-discovery` check clean Rust crates, but transport still patches Go Frontend. Clean dev `worker-batch` is a separate product from default-feature Matching and from release `evals.yml`. Preserve the latter's production guard checks before switching to a Worker build.
- The seven `matching-cancel-*.yml` jobs each request a default locked dev Rust server, readonly evals CLI and unoverlaid CGO-off SQL tool. At identical inputs these are three common products. Go server groups are clean (`forward`, `rust-peer`), cancel overlay (`fanout`, `reply`, compare generated contents), and distinct `arrival`, `reject`, `transient` overlays. `matching-eager-budget.yml` overlays the Go **test**, not the live server. Do not replace the test with a server artifact.
- `matching-rename-rpc.yml` and `matching-quorum-rpc.yml` both build the rename fixture, Go server, SQL tool, evals CLI and dev Rust server. Compare toolchain, CGO and source inputs before pooling. `matching-acceptance.yml` uses release and an SDK example. Cassandra examples are separate targets. The evals CLI is not `go test -mod=mod -c ./cmd/evals`.
- `restore-dispatch.yml` injects a different Worker provider. `restore-commands.yml` changes workflow visibility for tests. `worker-restore-completion.yml` runs checks and test targets, not a distributable server build. Keep test, format, scope and guard checks even on a product hit.

## Producer contract

Prefer a same-run producer with explicit consumer dependencies. Pin the repository revision, Go gitlink (`6f1263af4e13f70502187053004d4680d582e043` here), runner OS/architecture, resolved toolchains, lock/module inputs, build flags, feature set, profile and target. Hash effective sources including copied untracked files, generated overlays and their replacement bytes. `git diff` alone misses copied fixtures. Record product SHA-256 and variant manifest, preserve executable modes in an archive, verify before launch and fail closed on mismatches. Never promote instrumented outputs into clean checks. Setup-Go and rust-cache accelerate compilation but do not implement this contract. No workflow changes were made.
