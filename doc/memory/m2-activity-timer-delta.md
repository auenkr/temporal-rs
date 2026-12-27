# M2 activity timer fixture delta

Pick `c2537d41b35265be07a7468d48934387abba5f93` on `fb20ddcc` (original expiration suite). The four activity scenario files match `661d572e27d3502b94f74b29798db2ce8f425629` by Git diff. Coordinator confirmed Actions 52071563936 passed there; the M2 transplant has not run. The earlier expiration-only pass was 52070429641 at `3dd7270e`.

Only the optional retry delay and three new fixtures are added, plus extraction of StartStoppedHistory after M2's scheduler-specific downtime. Existing SwapHistory still stops History and waits 31 seconds for scheduler_unlimited before delegating. No changes to selectors, guards, scripts, workflows, settings or Rust.

For M2's separate wiring, retain `expiration` (14 records) and its existing selector. The additional modes in the green source were `duration` → HistoryActivityDuration (16), `shortened` → HistoryActivityShortened (10), and `overdue` → HistoryActivityOverdue(impl["history"]) (4). Scenario names are `history_activity_` plus mode. Only overdue expects the original implementation followed by Go in the restart log; others expect Go alone. Do not invoke these new names before registration: the unguarded base runner falls back to the default. Keep strict argument handling separate.

Overdue checks persisted retry and close timers while stopped, then unpolled terminal history after restart and Go takeover. It does not assert dispatch order or worker delivery. The separate public-poll rerun 52074020894 is excluded.
