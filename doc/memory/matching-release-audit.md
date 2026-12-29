# Matching release checks on 4c4ff3482

Frozen ref `wip/dec29-matching-release-audit` points to the same
`4c4ff3482bfc76166d2879d975bc6425196a78fc` as integrated CI
[52548649842](https://github.com/auenkr/temporal-rs/actions/runs/52548649842).
CI calls Evals without a scenario. Matching acceptance requires
`matching_combined` and coverage requires `matching_coverage`, so both
jobs skip by design even on full CI. Neither skip is a passing result.

[Acceptance job 162587067630](https://github.com/auenkr/temporal-rs/actions/runs/52549279506/job/162587067630)
passed TestMatchingAcceptance/go and /rust on separate PostgreSQL stores
with Go peers. Its ten rows per arm include official SDK probes before
and after Matching restart and backlog restart. Service ownership checks
require the three peers to keep their PIDs. Artifact 18158376136 contains
the comparison and binary hashes. All ten combined fixtures also passed.

## Inputs to the descriptor check

All seven runs concluded successfully on the frozen SHA. Combined supplies
the Nexus trace, while its other fixture artifacts lack the dedicated
client traces needed for the remaining methods. Reusing the existing
artifacts avoids another build for the descriptor comparison.

| Scope | Actions run | Artifact | ID |
|---|---|---|---|
| Describe | 52549271534 | matching-describe | 18156018611 |
| Combined | 52549279506 | postgres12-matching_nexus | 18157732557 |
| Default | 52549287026 | matching-trace | 18158631147 |
| Force including legacy unload | 52549294694 | matching-trace | 18157392665 |
| Polls | 52549301872 | matching-trace | 18158650092 |
| Dispatch | 52549307919 | matching-trace | 18158320769 |
| Replication | 52549314257 | matching-trace | 18159010358 |

[Coverage job 162602276260](https://github.com/auenkr/temporal-rs/actions/runs/52553659196/job/162602276260)
passed on the frozen SHA with exactly the seven inputs above.
`TestLegacyUnloadIsDistinct` passed. Go, Rust and Paired each reported
44/44 with empty missing lists. Each method shared at least one run,
window, caller and status on both sides. This does not establish equal
payloads, retry multiplicity or every status. Neither requested Matching
check exposed a release blocker. This result applies only to this SHA
and does not certify other services or the complete CI run.
