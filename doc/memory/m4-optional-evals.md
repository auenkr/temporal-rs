# Optional Matching and child cron comparisons on 77c7e03d

All runs use the existing GitHub Actions Evals workflow on `wip/m4-child-writes`
at `77c7e03d8bc16fde993cd25ba04b9b0181d012c5`, combining History 4fdb7324
and Matching 673935f7. Keep this held integration separate from main. Dispatch
one scenario at a time on a branch because Evals cancels overlapping runs.
The default CI 51902038644 and Matching 51902051577 passed separately.

The four Matching scenarios use automatic service selection and five iterations
per side on disposable PostgreSQL. Each iteration has three owner transitions,
for 15 Go controls plus five each Rust→Rust, Rust→Go and Go→Rust per scenario.

| Scenario | Actions run | Outcome |
| --- | --- | --- |
| `build_crash` | 51909225037 | Passed. All 30 interrupted writes rolled back at version 2. |
| `build_ack` | 51911206492 | Passed. All 30 caller-side reply losses retained version 3 and rejected the stale retry. |
| `build_redirect` | 51913129417 | Passed. All 30 takeovers rejected cycles and routed fresh work to bridge after deletion. |
| `build_forward` | 51914847758 | Passed. All 30 takeovers delivered through child polls, 30 to terminal and 30 to bridge. |
| `child_cron_handoff` | 51916633611 | Passed. One iteration per combination, all eight Go and Rust service combinations including the Go control. |

The forwarding scenario writes to root and polls partition 1. It gives no evidence
about child writes or simultaneous Matching hosts. The child cron comparison uses
the existing two-chain History replacement fixture described in [history-queues.md](history-queues.md).
All five workflows completed successfully on December 26, 2026. The documentation
branch leaves the tested SHA unchanged.
