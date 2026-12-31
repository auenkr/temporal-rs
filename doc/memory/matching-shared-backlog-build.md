# Sharing the Matching backlog test executable

## Equivalence and budget

At c12351550 all three backlog jobs checked out the same submodules
on ubuntu-24.04 x64 with the pinned Rust toolchain, CARGO_INCREMENTAL=0
and the same default feature set. The invocation is
`cargo test -p temporal-matching --lib --no-run --message-format=json`.
The database is selected at runtime. The Go overlay sets BACKLOG_DB
and invokes the Rust test executable with the ignored test
`backlog::tests::interop::node` and a BACKLOG_NODE configuration.
No database-specific flag enters compilation. Do not substitute the
separate multi-package test job or its feature resolution.

[Main 52938731106](https://github.com/auenkr/temporal-rs/actions/runs/52938731106)
at c538e28b6 used the same Rust, Go and eval sources. All three jobs
restored v0-rust-backlog-Linux-x64-a5e2f227-8b9c75fc. The cache and
build steps took 104 s for PostgreSQL, 109 s for MySQL and 101 s for
SQLite. Retaining the slowest path leaves 205 s before breaking even.
Allowing 20 s for the extra checkout and packaging plus 30 s per
consumer for download and verification suggested about 95 runner
seconds saved. This is an estimate, independent of elapsed time.

## Workflow

Revision 73bec4443 shares one compressed test executable within the
run, retaining the backlog cache namespace and original Cargo command.
Consumers fetch the producer's artifact ID, verify the uncompressed
SHA-256 and check that the executable lists the exact ignored test
before exporting its path. Missing or unusable transfers select the
original cache and build path. A producer compilation error still fails
the workflow. PostgreSQL and MySQL start during setup and the test
requires the original Compose health command to succeed. The three
database jobs retain their own test logs and summaries. The affected
selector, Clippy, package tests, Go reference cases and telemetry
selection are unchanged.

## Measured results

[Matching 52949965484](https://github.com/auenkr/temporal-rs/actions/runs/52949965484)
passed on attempt one. The producer used the same cache key but found
no entry. Its 147 s includes checkout, compilation, upload of the
38,565,694-byte artifact and post-job cache work. Download and verification
took 3 s each on MySQL and SQLite and 5 s on PostgreSQL. All consumers
skipped compilation. Each database matched the original 15 distinct
passing backlog test names with identical multiplicity, including
summary echoes. Clippy, the three package test suites and the separate
Go reference comparison passed.

| Runner seconds, before billing rounding | Main | Shared |
| --- | ---: | ---: |
| Rust backlog builds and transfers including producer overhead | 314 | 158 |
| Backlog jobs including the producer | 806 | 597 |
| Entire Matching workflow | 1,170 | 1,144 |

The measured build path difference was 156 s. The database jobs also
had different test timings. The independent package job increased from
179 s to 323 s and finished last. Overall elapsed time rose from 4m54s
to 5m37s. These runs show reduced aggregate build time, with no evidence
of an end-to-end speedup. Cache state and runner speeds varied.

[SQLite fallback proof 52950087673](https://github.com/auenkr/temporal-rs/actions/runs/52950087673/job/163937403662)
downloaded a compressed fixture with a deliberately mismatched digest.
The logs showed a failed checksum. The proof asserted download success,
verification failure and successful rebuild using the step outcomes,
then checked the executable came from a different path. All 15 SQLite
cases matched the baseline. The proof-only branch at 4670e420b omits
unrelated jobs and is excluded from the integration branch and timings.
