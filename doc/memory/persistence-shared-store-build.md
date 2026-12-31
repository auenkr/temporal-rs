# Persistence store server build reuse

## Inputs and break-even

At a560e36c0 every Persistence suite built the same default dev target
on ubuntu-24.04 x64 using Rust 1.100.1, the same checkout and submodules,
and `cargo build -p temporal-persistence-interop --locked`. There are no
matrix-dependent Cargo features, compilation flags or database inputs.
The Go overlay launcher selects RUST_STORE_DB at runtime. Each server is
a separate process against that runner's own database.

The [previous audit](main-push-queue-and-compatibility-cost.md) found
183 s of potentially redundant compilation per three-store run. In
[main 52938731158](https://github.com/auenkr/temporal-rs/actions/runs/52938731158)
at c538e28b6 the three jobs restored the same exact Rust cache key
`v0-rust-suites-Linux-x64-55590f80-8b9c75fc`. The locked builds took
101, 97 and 88 s. Including Rust setup, cache restore and post steps,
the three jobs spent 349 s on the Rust build path. Retaining the
slowest path (119 s) leaves 230 s for overhead before break-even.
Budgeting 20 s for the extra runner checkout and packaging and 30 s
per consumer for transfer and verification gave an estimated saving
of 120 runner seconds. This is a runner-time optimization. Waiting for
the producer can increase wall time.

## Scope

At 84444bbb6 the shared job uses the existing suites cache namespace.
It compresses the executable without stripping it and outputs the
artifact ID and SHA-256 of the uncompressed file. The artifact name
includes run and attempt. Each consumer checks the digest before
installing the executable at the original path. A missing output,
download error or failed verification leaves the original toolchain,
cache and locked build steps active. A compiler failure in the producer
still fails the workflow. The single-store selectors retain in-job
builds. The reset-fence job, database setup, Go test selectors, required
comparisons, summaries and three test.log uploads are unchanged.

When integrating later SQL selectors, keep their database lists and
test commands. The producer is opt-in for focused multi-store inputs.
Unrecognized focused selections that skip affected use in-job builds.

## Actions results

[Persistence 52946584100](https://github.com/auenkr/temporal-rs/actions/runs/52946584100)
restored the exact prior suites key. The entire producer took 122 s
including checkout, toolchain, cache, compilation and publication of the
38,096,800-byte archive. Download and verification took 4 s on SQLite,
4 s on PostgreSQL and 2 s on MySQL. All three skipped compilation. This
gives 132 s versus 349 s for the previous Rust path, a measured 217 s
difference including transfer and producer overhead. Compiler time and
transfer speed vary by runner.

[PostgreSQL-only control 52946697924](https://github.com/auenkr/temporal-rs/actions/runs/52946697924)
at the same SHA skipped the producer, download and verification. It
restored the same Rust cache, built in 82 s and passed exactly
TestRustQueueAckBoundary. This checks the no-artifact path. Corrupt
transfers and failed uploads were not separately injected.

The three-store run passed on attempt one. Go, Rust and eval sources
were identical to main c538e28b6. The per-database PASS and SKIP names
and multiplicities in the job logs matched that run, including the
summary echoes. The original summary counts were unchanged.

| Database | Passed | Skipped | Failed |
| --- | ---: | ---: | ---: |
| SQLite | 2,052 | 18 | 0 |
| PostgreSQL | 2,271 | 17 | 0 |
| MySQL | 2,056 | 16 | 0 |

All three persistence log artifacts were present and nonempty. Summed
job execution fell from 1,444 to 1,228 s (216 s, 15%, before billing
rounding). Elapsed time rose from 9m47s to 11m17s. The MySQL suite
alone ran for 492 s versus 420 s previously. The 90 s wall-time
difference includes that variation and the new producer dependency.
These observations do not establish a wall-time improvement.

## Separating startup from suite variability

MySQL finished last in both runs. Durations in seconds from the
Actions job and step timestamps, including queueing in the first row:

| Critical path | [Original](https://github.com/auenkr/temporal-rs/actions/runs/52938731158/job/163899359865) | [Shared](https://github.com/auenkr/temporal-rs/actions/runs/52946584100/job/163926619966) | Change |
| --- | ---: | ---: | ---: |
| Run creation to MySQL suite start | 160 | 181 | +21 |
| MySQL suite step | 420 | 492 | +72 |
| Suite end to workflow completion | 7 | 4 | −3 |
| Total | 587 | 677 | +90 |

The shared run spent 124 s from producer creation through completion,
including 2 s queued. This replaced 111 s of toolchain, Rust cache
restore and compilation on the original MySQL path. The consumer spent
2 s on transfer and verification. This accounts for 15 s of the 21 s
startup increase. The remainder includes selector and checkout timing.
The Go log durations for TestRustManagerSuites, TestRustStores and
TestRustManagers increased by 28.37, 22.46 and 6.70 s respectively.
Together these explain 57.53 s inside the suite. Timing alone does
not identify why those tests varied.

Commit c54a0f4a4 keeps the producer dependency. Starting all three
consumers before the producer finishes would charge idle runner time.
Instead each network database starts after checkout alongside Go setup
and artifact transfer or the in-job build. The existing Compose command
still waits for health. It publishes its exit code by atomic rename.
The suite requires a zero result and fails if no status arrives in
ten minutes. The readiness step prints the Compose log. SQLite has
neither step. The shared run's serial startup took 15 s for MySQL and
13 s for PostgreSQL. These are the potential savings at those timings,
with only the slowest path contributing to elapsed time.

[Focused run 52948981583](https://github.com/auenkr/temporal-rs/actions/runs/52948981583)
passed TestRustQueueAckContention once per database with no skips.
All three verified the shared executable, skipped compilation and
published nonempty log artifacts. The producer and transfers totaled
128 runner seconds. MySQL began startup at 10:36:45 UTC and reached
the readiness gate at 10:36:56. The suite began at 10:37:12. Of the
27 s from launch through readiness, 11 s overlapped setup and 16 s
remained at the gate. PostgreSQL had 17 s of setup and 1 s at the gate.
SQLite skipped both Compose steps. These timings demonstrate overlap,
not a measured reduction across full suites. The focused run did not
repeat full Persistence or the single-store control.
