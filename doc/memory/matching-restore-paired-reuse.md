# Paired V1 Matching replacement builds

`worker-restore-live.yml` adds the manual `matching-replace-paired` choice. Use it instead of dispatching both standalone predecessor choices when all four combinations are needed at one revision. Existing single-predecessor choices retain their two arms, result layout and 50-minute budget.

One disposable job builds the lag-instrumented Go server, SQL tool and lag-instrumented dev Rust `worker-batch` server once. It compiles two test executables, restoring the original `global_restore.go` before each rewrite. Both get the standby hold. Only `lifecycle-go.test` gets the separate `matching-original` launch. The Rust variant rejects that marker. Each predecessor retains its own `lag-launch.patch`. The job checks the revision and scenario, rejects identical launchers and checks all five product hashes before every arm. No executable is published, imported from another run or substituted into clean checks. The hashes detect changes after the build, not independent provenance or reproducibility.

The sequential order is Go→Go, Go→Rust, Rust→Go, Rust→Rust for Matching. The scoped restore Worker takeover remains Go→Rust throughout. The paired job allows 80 minutes including four 10-minute test limits. Each arm uses its own test process and `restore-live/<predecessor>/<successor>/` evidence. The runner recreates active and standby persistence and visibility databases between arms. The existing PID, executable, lag, checkpoint, durable effects, ack, stale poll, fresh traffic and cleanup checks still run. A failed test or missing PASS line fails the aggregate even if later arms pass.

## First paired observation and fixture correction

Run 52667138584 at `6ec5c3cf4` (artifact `restore-live` 18208647028) passed all 20 product checksum checks. Go→Rust, Rust→Go and Rust→Rust passed in 390.02s, 391.37s and 390.69s. Go→Go failed at 292.26s before SIGKILL. All seven inserts were covered by persisted ack, but zero remained at the cut. This is a missing test precondition, not evidence of failed takeover. The job took 29m33s including 24m30s for the test step. Do not infer a full-run speedup from a shortened arm.

Pinned Go `service/matching/pri_task_reader.go` initializes `lastGCTime` at reader creation. Completion can trigger range deletion after the default 15s or on a batch gap of 100. Waiting longer after zero retained rows cannot recover that cohort. The Go predecessor launcher now copies the original dynamic config per arm and sets `matching.taskDeleteInterval` to 15m only for `evals-restore-target` / `unpolled`, longer than the 10m arm bound. Seven real inserts remain below the unchanged batch threshold. This deliberately controls retention, not default predecessor GC timing. No rows are inserted by hand and no ack, ownership or cleanup state is edited.

Only the isolated active Go Matching process gets `matching-predecessor.yaml`. Both successor languages use the original config. The Rust predecessor is unchanged. The cut still requires a nonempty set of physical rows with original keys and payloads at or below persisted ack. The offline sample now requires every selected row to survive SIGKILL before launching the successor. Empty cuts still fail. No retry or skipped arm counts as success.

## Corrected paired observation

Run [52673097943](https://github.com/auenkr/temporal-rs/actions/runs/52673097943/job/163008860641) on `d6299272f8968ef9771018f19b81337b61c4a7fe`, artifact `restore-live` 18210616103, failed overall. Both corrected Go predecessor arms passed. All four cuts had persisted ack covering all seven inserts. Counts below are original physical rows still present at or below ack.

| Matching | Cut | Offline | Successor | Test time | Outcome |
| --- | ---: | ---: | ---: | ---: | --- |
| Go → Go | 7 | 7 | 7 | 400.16s | pass |
| Go → Rust | 7 | 7 | 7 | 390.70s | pass |
| Rust → Go | 0 | — | — | 301.97s | failed before kill at `restore_transport_test.go:1637` |
| Rust → Rust | 4 | 4 | 4 | 401.58s | pass |

The Go predecessor config scoped 15m to `evals-restore-target` / `unpolled`. Both replacement logs name the original `evals/config/global-restore.yaml` for the successor. Rust → Rust inherited its unmodified environment. These are launch settings, not a direct runtime readback. For all three completed swaps, ack never regressed, range IDs advanced from 1 to 2, 12 pre- and 12 post-kill probes per arm found no stale work, and each completed 32 distinct fresh tasks without extra delivery. Original rows were absent at traffic samples 0, 15, 30 and 75 seconds. Rust → Go passed only the pre-kill probe and had no retained row to test. There is no evidence about its successor in this run. Keep the strict gate and address Rust predecessor retention separately.

All 20 SHA-256 checks passed. Artifact `lag-products.sha256` prefixes are `dac3ac48f607` Go server, `0b283f57c049` SQL tool, `fe0abc4d27e4` Rust server, `074f21247c3b` Go launcher and `a8ef02d2bd0a` Rust launcher. One build set served all arms. Job time 31m18s (03:42:24–04:13:42 UTC), test step 25m03s. No full-run speedup claim because one arm stopped early.

## Original focused test proposal

Use `matching-replace` to isolate Go predecessors or `matching-replace-paired` for all four arms, not both by default. The paired run above already exercised the correction.
