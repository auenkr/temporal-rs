# Open Frontend cursor transfers with Rust History

On `34118e35c` take `4f5e9d7b8` and its manual-only cleanup together.
[Actions 52476418788](https://github.com/auenkr/temporal-rs/actions/runs/52476418788/job/162340151534)
passed at `4f5e9d7b88458d160e157561a50e1dd6217f14f8` with a temporary branch
trigger. [Artifact 18126746884](https://github.com/auenkr/temporal-rs/actions/runs/52476418788/artifacts/18126746884)
has digest `sha256:4a0deef58a1c097c267fe863de1790c0085423b7fe5865f5892b5477d18de864`.
For retained public checks set CANARY_OPEN_CURSOR=true and CANARY_RUST_HISTORY=true.

The official Go SDK v1.51.0 client first exercised pinned Go
`6f1263af4e13f70502187053004d4680d582e043` on an isolated PostgreSQL pair.
The second arm used fresh databases and Rust History PID 24801 throughout.
Go Matching and system Worker also retained their identities. The
predecessor `44893abb-efdb-4b7a-88b3-16450f099263` continued as new to
`83852b8c-98a4-498a-af3c-d2e466a94d52`.

| Append after page | Settled events | Frontend PID change | First resumed event |
| --- | ---: | --- | ---: |
| 2 | 332 | Go 24802 → Rust 25669 | 57 |
| 5 | 336 | Rust 25669 → Go 25730 | 142 |

Both arms started at 328 events. With a requested size of 17 the page
lengths were 27, 29, 28, 28, 29, 28, 28, 29, 28, 28, 29 and 25 events
in both arms. The final page included IDs 312–336, including all eight
new events exactly once. The finish signal came after exhaustion and
the final predecessor had 361 events.

Across arms the checker matched every predecessor event ID and type,
including workflow tasks, event references, timer and activity IDs,
attempts, signal names and input payloads. Run-specific IDs, identities
and timestamps differ. Within each arm the paginated events matched the
SDK iterator exactly and each prefix matched the final history. Read-only
PostgreSQL checks compared all persisted events across 18 executions,
12 current rows and 18 visibility rows. All 54 public and 30 SQL rejection
controls passed.

This covers two settled appends and graceful Frontend replacement with
one stable History owner. Go Frontend served the last page. History
replacement, growth exceeding a gap fetch and concurrent last-page
writes remain outside scope. Other cursor modes were not rerun.
