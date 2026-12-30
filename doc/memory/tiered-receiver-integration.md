# Combined tiered sender, receiver and schedule arrivals

Candidate 386ed00864475018275eec955e032131ed4b5436 on
wip/dec30-receiver-9f8f6302c applies 8b92ced7e..140add6b5 above
[corrected sender and schedule integration](tiered-arrivals-integration.md)
9f8f6302c. The five input files matched their source base and the five
resulting files matched 140add6b5. Relative to main 107c1c963, the only
workflow delta is history-tiered-ack.yml. The scheduler formatting fix,
shared binary caches and [attempt selection](evals-attempt-selection.md)
are intact. The earlier red run was left alone.

## Focused receiver evidence

[Receiver notes](history-tiered-replication-ack.md) describe the separate
[equal-shard probe](https://github.com/auenkr/temporal-rs/actions/runs/52766889723)
and [mapped probe](https://github.com/auenkr/temporal-rs/actions/runs/52768886781).
The Go sender and each receiver restored the missing terminated root with
three events after HIGH was advanced separately. For the mapped 4-to-8
case the sibling advanced without storing a copy. The receiver validates
the source identity, version tip, target, completed state, active global
namespace and shard ownership. Application must succeed before ACK.
The evidence covers forced LOW snapshots with transition history disabled.
The standard matrix does not rerun these manual probes or the selected
scheduler fixture.

## Combined run

The CI API returned zero matches for the candidate SHA before one
full=true dispatch of [52773704118](https://github.com/auenkr/temporal-rs/actions/runs/52773704118).

Attempt 1 passed in 24m02s from 14:48:38 to 15:12:40 UTC on 2026-12-30.
[Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52773704118/job/163344720238)
passed cargo fmt --all --check, Clippy, all-target build, tests and Go
comparisons. Logs include five sender guards, four receiver tests including
snapshot_source_must_match_closed_run_and_tip, and 9,893 matching protobuf
messages. Only affected was skipped by design.

[Final verifier](https://github.com/auenkr/temporal-rs/actions/runs/52773704118/job/163359331008)
selected all eight attempt-1 directories. All 23 reports passed with the
same 22 scenarios across 16 distinct service combinations. All ten
artifacts were unexpired and associated with the candidate. The SHA-256
digests logged by each of the eight lanes matched the API values for both
binary archives. The verifier's eight downloaded digests matched the eight
lane archives individually. The table records digest prefixes for lookup.

| Job | Job ID | Seconds | Artifact ID | SHA-256 prefix |
| --- | --- | ---: | --- | --- |
| check | 163344720238 | 769 | none | |
| Build Go | 163344721127 | 109 | 18250183919 | 3b5e6c3555df04c5 |
| Build Rust | 163344720847 | 844 | 18251308735 | 8ffeeb24b0983bab |
| rust_frontend_history | 163353281098 | 569 | 18252396412 | 617eda185de9c5ea |
| rust_matching | 163353281099 | 555 | 18252605527 | 75d5df86146efc11 |
| rust_frontend | 163353281129 | 569 | 18252851119 | fda22f352cf00c74 |
| rust_together | 163353281153 | 577 | 18253185229 | aa2fd8031bcccb5b |
| rust_frontend_matching | 163353281208 | 568 | 18252651577 | e8828a32a8a877ad |
| rust_history | 163353281284 | 582 | 18252615866 | c2336ca6724afc3a |
| baseline | 163353281297 | 383 | 18252086544 | fce5143e9b073fed |
| rust_history_matching | 163353281398 | 531 | 18252441906 | 1d16f62c8f190fd1 |
| All combinations passed | 163359331008 | 6 | none | |
