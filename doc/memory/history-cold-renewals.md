# Cold standby after two replicated heartbeat renewals

M2: take `991b130e81f868d80a3753b01403fbeb9222f03c` on `2bb913bf4` plus this note. Dispatch `history-cold-renewals.yml`. Actions `52146191905` passed four jobs at that revision with Go `6f1263af4e13f70502187053004d4680d582e043`. Only standby History varies. No production change.

The cold fixture isolates Go History from Matching and Worker, as Rust already is. It allows 55s per heartbeat window for restart instead of changing the warm 30s control. Both send distinct checkpoints at about 9s and 18s. After both are replicated, kill and reap standby History only, start the same executable with the same database and verify the new PID and binary. Before promotion require the same running attempt, exact second heartbeat timestamp and details, count two, no outcome, byte-identical ordered CHASM rows and unchanged db_record_version. Both old physical timers and the unique matching final timer must still have their original serialized bytes.

| Cold History | Job | PID change | Second checkpoint / final due / close UTC, December 27, 2026 |
| --- | --- | --- | --- |
| Go | 161246272740 | 25917 → 26416 | 17:45:47.538394653 / 17:46:42.538394653 / 17:46:42.541335777 |
| Rust | 161246273057 | 26879 → 27469 | 17:47:51.997883959 / 17:48:46.997883959 / 17:48:47.000709476 |

Both promoted before the original deadline. At five seconds past each superseded deadline, attempt one was still running with the second checkpoint intact. Both closed only after the final due time with exact Heartbeat failure details, MaximumAttemptsReached and one Outcome at v2/count 4. The same close time and durable rows remained stable 12s later. Warm jobs Go `161246273106` and Rust `161246273053` also passed. This does not prove individual stale timer dequeues, mixed-binary restart, multiple attempts or stability beyond the observation window.
