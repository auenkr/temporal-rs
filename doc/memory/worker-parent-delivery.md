# Original system signal consumed by a parent-only fixture

[Actions 52548328671](https://github.com/auenkr/temporal-rs/actions/runs/52548328671/job/162583750582)
passed at `acf55e614` after runner formatting. [Artifact 18157745560](https://github.com/auenkr/temporal-rs/actions/runs/52548328671/artifacts/18157745560)
contains process logs, binary hashes, protobuf histories and paired traces.
Base `8753932ee`. Pick `116bfa5da` for non-starting registration and options
construction. Preserve any newer Global provider checks and host identity
wiring on integration. Take the final test fixture, eval and manual workflow
separately. No service selector, namespace guard or manager was changed.

The disposable job compiled tests/fixtures/parent_only.rs as a separate
example. It uses namespace_service with a single ring allocation, system
namespace ID and name checks, enabled parent policy, exact queue validation
and the membership address. The Rust process did not poll default or DLQ.
The scoped Global constructor still rejects temporal-system. Four focused
registration, identity and namespace guard tests passed.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` supplied History,
Frontend and Matching. The Worker was stopped before an SDK parent closed
with eleven ready children. SQL located the only system processor run.
Its three public events were preserved exactly through completion after
Worker restart. No signal was copied or submitted by the harness.

| Worker | PID | Original system run | Workflow suffix |
|---|---|---|---|
| Go | 31990 | 0ad91be8-a8db-45b8-a531-181751a5663e | 425 |
| Rust fixture | 32243 | eb17f0d2-4ba8-4d5b-8e45-bee46815786c | 109 |

Both poll kinds on temporal-sys-processor-parent-close-policy reported
temporal-system@127.0.0.1:7239. Each processor finished at event 12 with
one first-attempt activity. Both payloads selected the exact parent and
three child runs. Two terminated, one canceled and eight survived until
released. The Worker stopped cleanly. SQL next-event pointers agreed with
public reads and no processor activity row remained.

Stock automatic activation remains blocked. It needs a production
parent-only owner independent of namespace allocation, configuration
changes with safe drain and restart, and shutdown and failure handling
with outstanding system tasks. The current per-host placement explicitly
requires an eval namespace. Do not open the combined Global group to solve
that. This job excludes Rust History, multi-host delivery and remote forwarding.
