# Combined harness and heartbeat verification

[Full CI 52742709998](https://github.com/auenkr/temporal-rs/actions/runs/52742709998)
tested 95b0c732d4c2dc19c8ff1087e6d758cb5ed94d1e on
wip/dec30-harness-heartbeat-54ad72ee3. Its parents are main 54ad72ee3,
[Go harness reuse](go-harness-reuse.md) 712c89687 and
[heartbeat retry cap](worker-heartbeat-retry-cap.md) 1fe686de5.
The CI API returned zero runs for the combined SHA before one manual
dispatch with full=true. This bypasses affected-package selection and
enables the namespace cleanup comparison. The paired heartbeat refusal
proof is in the linked focused run, separate from this matrix.

## Workspace check investigation

Durations below are Actions step seconds. The two earlier full runs both
missed Rust and Go check caches. Even with identical Rust cache keys, cold
runner times vary substantially. Do not attribute the entire difference
between runs to the branch changes.

| Check job | Clippy | Build all targets | Rust tests | Go fmt, vet, tests | Namespace cleanup | Proto comparison |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [163004547432](https://github.com/auenkr/temporal-rs/actions/runs/52671780275/job/163004547432) | 129 | 273 | 81 | 119 | 89 | 35 |
| [163215708824](https://github.com/auenkr/temporal-rs/actions/runs/52735567062/job/163215708824) | 194 | 391 | 93 | 187 | 130 | 52 |
| [163239691843](https://github.com/auenkr/temporal-rs/actions/runs/52742709998/job/163239691843) | 190 | 386 | 94 | 185 | 127 | 50 |

The combined check passed in 17m48s. It ran the final heartbeat throttle
regression, compared five namespace cleanup traces and verified 9,893
protobuf messages of 1,571 types (8,937 byte-identical, seven named cases).

- Rust requested v0-rust-check-Linux-x64-384145ca-8b9c75fc and missed.
  The repository cache API listed zero v0-rust-check entries during the run.
  The Rust release job restored v0-rust-rust-Linux-x64-384145ca-8b9c75fc
  (434,406,198 bytes). That job builds a different profile. Its cache is
  separate from the debug and Clippy artifacts. Only main saves Rust checks.
- The check job keys setup-go on evals/go.sum alone. The three jobs saved
  the same key ending in 961c45d4f458363593b5289dffd45306d21e5b0e83846e6128d82e40df7462db
  on three sibling refs, each about 521 MB. They cannot read one another.
  Main had a different key for go/go.sum plus evals/go.sum. The harness
  binary cache does not cover go vet or go test.
- Clippy and the all-target build took 576 seconds together. The subsequent
  workspace test command spent just 0.76s preparing test binaries. In contrast,
  the Go cleanup overlay finished at 11:57:14 UTC, about three seconds into
  that step. Cargo then compiled dependencies including tokio and rustls for
  the package-specific worker test until 11:59:16. The standalone proto test
  profile took another 46.74s. Package selections can change the unified
  feature set, so substituting workspace binaries could change coverage.

First measure a trusted full main seed of the existing check job and a
subsequent branch restore. Keep the Rust profiles separate. Compare the
actual cache hits, transfer time and saved compilation time before changing
keys. If cold time still matters, a separate concurrent Go fmt/vet/test
job can overlap Rust compilation. Account for runner queue time and the
Go dependencies still needed by both comparisons. Retain all checks,
including the exact package-specific commands, overlay, ignored proto test,
and failure reporting. No check workflow changes or main dispatch were
made during this investigation.

## Build jobs

- Go 163239692380 took 155s. Server and SQL binaries restored in 3s. The
  harness missed and built in 128s. The heartbeat probe changed the evals
  tree and there was no matching main seed.
- Rust 163239692403 took 862s. The heartbeat change altered the Rust tree.
  Both exact releases missed. Production took 652s and worker-batch 167s.
  The distinct-binary assertion passed. Lanes started one to two seconds
  after this job completed.

## Run inventory

Attempt 1 passed on 2026-12-30 from 11:42:25 to 12:07:01 UTC (24m36s).
Twelve jobs passed. Only affected (163239694491) was skipped by design.
[All combinations passed](https://github.com/auenkr/temporal-rs/actions/runs/52742709998/job/163252565975)
verified the same 22 scenarios in 23 result files across 16 distinct
service configurations, including eight all-Go baselines. The critical
path followed Build Rust, rust_frontend and the final verification.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163239691843 | 1068 | none |
| Build Go | 163239692380 | 155 | [bin-go](https://github.com/auenkr/temporal-rs/actions/runs/52742709998/artifacts/18237154963) 18237154963 |
| Build Rust | 163239692403 | 862 | [bin-rust](https://github.com/auenkr/temporal-rs/actions/runs/52742709998/artifacts/18237789714) 18237789714 |
| baseline | 163247251601 | 407 | 18237893715 |
| rust_frontend_matching | 163247251624 | 567 | 18239061357 |
| rust_matching | 163247251628 | 560 | 18238823187 |
| rust_frontend_history | 163247251635 | 546 | 18239580914 |
| rust_history_matching | 163247251679 | 533 | 18238362706 |
| rust_frontend | 163247251704 | 596 | 18238838953 |
| rust_together | 163247251734 | 553 | 18237668929 |
| rust_history | 163247251792 | 536 | 18239190990 |
| All combinations passed | 163252565975 | 10 | none |

Lane artifacts are named evals- followed by the job name. The docs-only
follow-up records this inventory without changing the tested implementation.
