# Rust History as the native workflow callback sender

[Actions 52599000056](https://github.com/auenkr/temporal-rs/actions/runs/52599000056) passed on f71d7915bbe21b86816dad27c45defc095fe1c46, based on main 80e1864a9 plus the [pinned Go sender comparison](history-nexus-automatic.md). Comparison job 162769795014 verified both retained Go ZIP digests from 52594082553 and compared eight ordered sender markers per Frontend. The [manual workflow](../../.github/workflows/history-nexus-rust-sender.yml) needs those archives while retained.

| Target Frontend | Job | Artifact | SHA-256 |
| --- | --- | --- | --- |
| Go | 162759706691 | 18179116597 | 05468157f737a95fbd8d121122777206229b6b9bfa24afb64ce3bcbee0ef7857 |
| Rust | 162759706089 | 18178359359 | cbf5d084c6bef72c1ffe6246ebc0902adf73518d26d129ef66db28982a935c07 |

## Reporting and delivery

[Initial run 52596908826](https://github.com/auenkr/temporal-rs/actions/runs/52596908826) confirmed Rust owned sender History but returned zero callbacks through DescribeWorkflowExecution on both arms. The test stopped before recovery. That run cannot establish whether delivery failed. Rust History omitted callback info from the response. The fix reads checked CHASM workflow-close registrations, maps their trigger, spec, request ID, state, attempt, failure and timestamps, and excludes internal scheduler credentials. Dispatch, retry, mutation and reset logic are unchanged. Update callback projection, HSM fallback and dynamic circuit-breaker reporting are outside this change.

Both target Frontends passed Go → Go, Rust → Go, Rust → Rust and Go → Rust History replacement. All eight first attempts returned 503 without a retryability header. Sender SQL and public Describe agreed on attempt 1 BACKING_OFF with a scheduled retry. Target SQL stayed unchanged while History was absent. The native Rust scheduler delivered attempt 2 after recovery, received 200, and reached SUCCEEDED in SQL and Describe. Each target persisted one result, advancing version 3 → 4 and transition 2 → 3. Live and cold Go reads matched.

## Fixture boundary and integration

The independent sender runs Rust History at 127.0.0.2:7234 and Go Frontend, Matching and Worker. Each job verifies sender executables and port ownership. A [runner-only observer](../../rust/fixtures/nexus_sender_response.rs) records the HTTPS status and retry-header count after the HTTP call. The ordinary target binary is restored before launch. The fixture uses verified loopback TLS, isolated sender PostgreSQL, and a 15-second retry policy. It polls for evidence without submitting another request. This covers a successful workflow result with one outage, excluding sender restarts and other retry schedules.

Above the Go fixture, take 07a2a2e74 for the sender comparison, ff1755b3d for reporting and e3f2a81b9 for independent SQL checks. The checked_callbacks visibility prerequisite abc917aa4 is already present in cb796a2ab through reset integration. Skip it there. Skip temporary triggers and restorations.
