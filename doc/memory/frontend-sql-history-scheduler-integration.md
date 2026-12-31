# Frontend, SQL, History and scheduler integration from e1cbb7b8d

The pushed candidate is wip/dec31-combined-e1cbb7b8d at
87e2e07ca1afb11ffd88a8134b49faddaa3edb59. Its base is main
e1cbb7b8d6e14d7cff7dab5ce6412c15c47af392. Matching recovery through
645518059 was already present via 966b01422. Fast-forwarding to 3e079e939
added only the [prior evidence](matching-sql-history-ci-integration.md).

| Area | Source delta | Integration |
| --- | --- | --- |
| [Frontend readiness and SQL visibility](sql-visibility-production-chasm.md) | db151bd29..4d8ac8196 | 698a138d6 |
| [History failback and replay](history-accepted-update-failover.md) | 8feffb69c..a5df8474d | 53646ee37 |
| [Scheduler transfer and takeover](scheduler-registration-lookup.md) | 68ab2e943..c01aa876a | eace8c9d9 |

Each range starts at a verified ancestor of its source tip. Three-way
application retained main's formatting, CI reuse, shared store digest
check, build fallback and Compose readiness. Scheduler shadow checks
remain behind eval-scheduler-chain. CI and the matrix verifier are unchanged.

[Preflight 52964866423](https://github.com/auenkr/temporal-rs/actions/runs/52964866423)
checked out eace8c9d9e0a4e9b61d011799e164a2d5bcd06aa. Go and Rust formatting
returned the same tree c033b129f8faf4e8157006e7d5a1292c9a12ed95. Locked
workspace Clippy passed for all targets with warnings denied.

[Full CI 52965333826](https://github.com/auenkr/temporal-rs/actions/runs/52965333826)
was dispatched once for eace8c9d9. Its overall conclusion is failure.
Rust checks, builds, workspace tests, namespace cleanup and protobuf
comparisons passed. Go vet caught a copied protobuf mutex in the reverse
task error message. The only subsequent code change passes &events to
fmt.Errorf in admin_stream.go. [Go harness 52967187431](https://github.com/auenkr/temporal-rs/actions/runs/52967187431)
checked out 87e2e07ca and passed gofmt, go vet and go test for all evals.
Both commits have Rust tree 64168d7d2a34ba4ee070c2c723cde132e5c15df7.
The corrected head has no full CI dispatch. Do not use this as green
exact-commit CI evidence for reuse.

The first rust_history lane's all-Go baseline failed queue_executors with
"delete running: after 45s: namespace rate limit exceeded" before Rust ran.
Only that lane and its dependent verifier were retried within the same run.
The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52965333826/job/164005943072)
accepted rust_history attempt 2 and seven attempt-1 lanes. All 23 reports
passed the same 22 scenarios with the expected service selections and SHA.
The eight selected archives and bin-go and bin-rust were nonempty, unexpired
and associated with eace8c9d9. The failed attempt-1 artifact remained
available separately and was excluded. No rate limits or guards changed.
