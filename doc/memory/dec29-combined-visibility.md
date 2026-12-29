# Standalone visibility and manual SDK integration

`wip/dec29-combined-visibility` starts at [the earlier candidate](dec29-combined-next.md) `6b28928e9`. The proof ref `wip/d29-visibility-ci` pins `03f1029377304534b6f8df639c6911ce18446408`. This branch adds no push triggers and leaves production service selection unchanged.

## Full CI on the frozen revision

[Checks](https://github.com/auenkr/temporal-rs/actions/runs/52475588452/job/162337416879) passed formatting, Clippy, build, Rust tests, Go harness checks, cleanup parity and protobuf comparison. [PostgreSQL evaluations](https://github.com/auenkr/temporal-rs/actions/runs/52475588452/job/162343387947) passed rendered configuration, the Go baseline, individual and combined service swaps, production and unported-service guards, and isolated Rust Worker comparisons against eight Go Worker controls. [Artifact 18129613368](https://github.com/auenkr/temporal-rs/actions/runs/52475588452/artifacts/18129613368) retains the output. Matching acceptance, Matching coverage and timing audit were skipped.

Both the candidate and proof refs stay at the tested revision. The separate notes branch adds only documentation, including the SDK owner's `95d28418c` evidence for 11 retained sources, 53 SQL summaries, 48 held snapshots and 27 ledger pairs.

## Standalone activities

`ad0b7f2ef` applies only the History changes from `7304a2790..80f41423d`. Applying the patch preserves the newer descendant snapshot and retry admission rules in standalone.rs. History now persists the logical visibility task and queue entry with the activity change and selects the activity lease for publication. There is no backfill for older missing rows.

`cf5316042` and `4f01119c0` include the [listing and handoff fixtures](dec29-worker-list.md) through `4ee23605e`. The pre-ack hook is a disposable build input under rust/evals, outside the server build. The source branch's temporary workflow is excluded.

The following are source-branch results. The full CI matrix does not run these specialized crash fixtures.

- [Rust History](https://github.com/auenkr/temporal-rs/actions/runs/52465794570/job/162305356178) and [Go control](https://github.com/auenkr/temporal-rs/actions/runs/52467762365/job/162311807525) covered lifecycle and listing on both Frontends. Go timestamps can differ, so the control checks ordering and stability.
- Both History directions on both Frontends passed [graceful replacement](https://github.com/auenkr/temporal-rs/actions/runs/52468647356), [crash before publication](https://github.com/auenkr/temporal-rs/actions/runs/52470500213), [pending terminal updates](https://github.com/auenkr/temporal-rs/actions/runs/52472268669) and [crash after commit before acknowledgement](https://github.com/auenkr/temporal-rs/actions/runs/52473868700). In the last case, the successor replayed two task IDs and the row-change count stayed at two through five seconds. This does not establish final queue cleanup or indefinite deduplication.

## Manual SDK workflows

The SDK paths match `f314bb6b6` on top of `2a233fca8`. This includes the [earlier canary and soak](sdk-canary-manual-candidate.md), application worker loss, long histories, [delivery observations](sdk-canary-application-defaults.md) and [Frontend cursor handoff](temporal-sdk-frontend-cursor.md). All six workflows use workflow_dispatch only. The temporary replay caller is excluded.

[Retained replay](https://github.com/auenkr/temporal-rs/actions/runs/52474603006/job/162334183074) built the clients and checked the source evidence. It did not start fresh services. The application uses the Go SDK. Cursor replay waits for channel recovery after graceful replacement. It does not establish uninterrupted availability or concurrent append behavior. The earlier two scheduler SQL deadline misses and five unmatched History rows remain open.
