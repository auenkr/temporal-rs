# Committed signal retry after History restart

[Actions 52984311732](https://github.com/auenkr/temporal-rs/actions/runs/52984311732) passed on cec945170 from 5b98e517e. [Artifacts](https://github.com/auenkr/temporal-rs/actions/runs/52984311732/artifacts/18338129717) include relay events, restart.json, process logs and timing summaries. Select history_restart in Frontend rolling network to run only TestFrontendCommittedHistoryRestart. The [rolling load test](frontend-rolling-commit.md) retains its original concurrency, timing and visibility requirements.

Eight isolated PostgreSQL store pairs covered four Go-to-Go controls, two Go-to-release-Rust handovers and two release-Rust-to-Go handovers. Each trial ran one workflow. The application worker started after retry to keep the execution open across the restart. Pinned Go History, Matching and server Worker were used throughout.

1. The relay held the original signal reply. The other Frontend read exactly one release signal from History before authorizing a TCP reset. The original caller received Unavailable.
2. SwapHistory stopped Go History with SIGTERM. Both Frontends had to observe ring removal and rejoin. The fixture verified the new History executable and PID, stable peer processes and unchanged signal event ID through the replacement Frontend.
3. Only after that read did the fixture resend the same workflow ID, run ID and request ID through the other Frontend. The relay checked both sends, route and ordering. The worker then consumed the signal and completed its four-second timer.

All eight completed histories were contiguous with one start, one signal at event 3, one timer start and fire, one successful completion and the expected workflow result. No lost or duplicate signals.

| Frontend path | Trials | Stop through reread (s) | Relay retry arrival through client acknowledgement (ms) |
| --- | --- | --- | --- |
| Go to Go | 4 | 5.332–5.847 | 11.157–11.647 |
| Go to Rust | 2 | 5.336–5.595 | 10.976–11.084 |
| Rust to Go | 2 | 5.343–5.849 | 11.300–11.744 |

These ranges describe a single Actions runner with 5 ms delay per relay direction. The retry interval excludes the initial client-to-relay leg. PostgreSQL stayed online. This tests a graceful History process restart with a pending workflow task. It does not establish storage crash recovery, Rust History behavior or throughput under load.
