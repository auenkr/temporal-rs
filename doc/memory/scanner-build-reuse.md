# Scanner workflow build reuse

The comparison jobs in `scanner.yml` share binaries within a run. The Go
producer uses the pinned Go tools action from `9e0b096bc` after checkout and
setup-go. The Rust producer selects the scenario list once and passes it to
the comparison matrix. Every current list needs the SDK scanner example.
Only the default, pgx and history server selections require the worker-batch
server. They include `server` or `history-server`. If adding an independent
disabled or shutdown selector, include it in the server build condition.

The standalone server scenario downloads only the Rust server. History
server scenarios retain both Rust products. Other scenarios download only
the example. Each comparison restores executable permissions, checks out
the pinned Go tree, installs its own schema and runs the original Go overlay
test with the scenario-specific configuration. Unit tests stay independent.
The transient checks still use the repository Rust toolchain for rustfmt.

The default matrix has 17 scenarios on two stores. Previously that requested
34 Go pairs, 32 scanner examples and eight Rust servers. The new default
requests one of each. These counts describe build commands before cache hits.
The full matrix was not dispatched for this change.

## Focused evidence

[Run 52666781408](https://github.com/auenkr/temporal-rs/actions/runs/52666781408)
at `9cd7d4287` passed all nine jobs with `pgx_only=true`. The six isolated
comparisons covered scan, history-store, history-disabled, server,
history-server and history-shutdown. Each retained the four pgx role checks.
One Go pair (artifact 18207340189), one example (18207012822) and one Rust
server (18207127877) served the run. Artifacts have one-day retention.

[Rust producer 162988177801](https://github.com/auenkr/temporal-rs/actions/runs/52666781408/job/162988177801)
checked that the store expression and the scenario expression before JSON
decoding matched `75d8399a7` exactly. It checked the nine scenario lists for
server requirements, unit steps and unchanged inventory and overlay checks
apart from toolchain setup. The first attempt, 52665022595, stopped before
comparisons because the temporary check matched its own text. Using the
whole step line fixed it. The one-time check and extra fetch depth were
removed after validation. Small selectors were checked statically only.

Summed job durations from Actions started_at through completed_at, in seconds,
exclude queue time and include setup, transfers and post-job work.

| Successful pgx run | Unit | Go producer | Rust producer | Six comparisons | Total |
| --- | ---: | ---: | ---: | ---: | ---: |
| [52655595344](https://github.com/auenkr/temporal-rs/actions/runs/52655595344) at c8b86d274 | 310 | embedded | embedded | 2494 | 2804 |
| [52666781408](https://github.com/auenkr/temporal-rs/actions/runs/52666781408) at 9cd7d4287 | 245 | 196 | 404 | 947 | 1792 |

The second run used 1,012 fewer runner-seconds (36.1%). This compares two
successful runs on different commits with variable cache and runner conditions.
It does not predict wall time or billing. The failed validation attempt
separately consumed 479 seconds across unit and both producers.

For integration use the net change above `ce972f728` with the existing Go
tools action. That prerequisite commit copies only the action from `9e0b096bc`.
