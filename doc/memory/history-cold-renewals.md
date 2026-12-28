# Cold standby after two replicated heartbeat renewals

M2: take `991b130e81f868d80a3753b01403fbeb9222f03c` on `2bb913bf4` plus this note. Dispatch `history-cold-renewals.yml`. Actions `52146191905` passed four jobs at that revision with Go `6f1263af4e13f70502187053004d4680d582e043`. Only standby History varies. No production change.

The cold fixture isolates Go History from Matching and Worker, as Rust already is. It allows 55s per heartbeat window for restart instead of changing the warm 30s control. Both send distinct checkpoints at about 9s and 18s. After both are replicated, kill and reap standby History only, start the same executable with the same database and verify the new PID and binary. Before promotion require the same running attempt, exact second heartbeat timestamp and details, count two, no outcome, byte-identical ordered CHASM rows and unchanged db_record_version. Both old physical timers and the unique matching final timer must still have their original serialized bytes.

| Cold History | Job | PID change | Second checkpoint / final due / close UTC, December 27, 2026 |
| --- | --- | --- | --- |
| Go | 161246272740 | 25917 → 26416 | 17:45:47.538394653 / 17:46:42.538394653 / 17:46:42.541335777 |
| Rust | 161246273057 | 26879 → 27469 | 17:47:51.997883959 / 17:48:46.997883959 / 17:48:47.000709476 |

Both promoted before the original deadline. At five seconds past each superseded deadline, attempt one was still running with the second checkpoint intact. Both closed only after the final due time with exact Heartbeat failure details, MaximumAttemptsReached and one Outcome at v2/count 4. The same close time and durable rows remained stable 12s later. Warm jobs Go `161246273106` and Rust `161246273053` also passed. This does not prove individual stale timer dequeues, mixed-binary restart, multiple attempts or stability beyond the observation window.

## Switching standby History implementations before promotion

M2 pick `7c0d7f78541ab2aa7e22b8e91a9cb7ad0e5972e0` on `1e80d8d59`.
[Actions 52148082027](https://github.com/auenkr/temporal-rs/actions/runs/52148082027)
passed both `swap-repeated-heartbeat` directions, both same-binary cold
controls (161252349097 and 161252349402) and both warm controls
(161252349488 and 161252349365). The pin and deadlines above are unchanged.
No production changes. Dispatch `history-cold-renewals.yml` for all six.

| Standby | Job | Verified PIDs | Second checkpoint / final due / close UTC, December 27, 2026 |
| --- | --- | --- | --- |
| Go → Rust | 161252349426 | 25717 → 26246 | 18:01:18.342356011 / 18:02:13.342356011 / 18:02:13.346020366 |
| Rust → Go | 161252349371 | 26827 → 27384 | 18:02:42.328412137 / 18:03:37.328412137 / 18:03:37.331299220 |

Only standby History was killed and reaped. Verify both binaries using
`/proc/<pid>/exe` against the expected executable. Before promotion, the new
process reported the same running run and attempt one, heartbeat count two,
exact last heartbeat details and timestamp, no close or outcome. Ordered
CHASM metadata/data and execution record version matched. Cold cases now
also compare every matching PostgreSQL timer row across restart, including
shard, visibility timestamp, task ID, encoding and serialized bytes. Each
superseded payload remained present once and the final timer matched once.

Both promotions completed before the original deadline. At five seconds
past each superseded deadline the second checkpoint was still running.
Only the final deadline produced a Heartbeat timeout carrying the second
checkpoint and MaximumAttemptsReached, with Outcome version 2/count 4.
The close timestamp is now checked explicitly alongside unchanged durable
rows 12 seconds later. These observations cover one attempt and the stated
window. They do not establish individual timer dequeue order or longer-term
absence of duplicate work.

## Combined M2 verification on ee8288075

[Actions 52277567173](https://github.com/auenkr/temporal-rs/actions/runs/52277567173)
passed all eight jobs at `6c05af2f49da6968d8dce43964e2512f53877e83` on
`wip/m5-passive-heartbeat-renewal`. The four fixtures in
`history-cold-renewals.yml` share the namespace smoke comparison. Each
starts with Go active. Columns identify the initial standby History.

| Fixture | Go standby job | Rust standby job |
| --- | --- | --- |
| renewed-heartbeat | 161669500201 | 161669499878 |
| repeated-heartbeat | 161669499791 | 161669499931 |
| cold-repeated-heartbeat | 161669500061 | 161669499837 |
| swap-repeated-heartbeat | 161669499561 | 161669499766 |

This integrates the renewal work from `892a4b7ee` through `b8635e2f4`
once, including `a719fb6f2`, adapted to M2's import modes. Preserve the
locally queued leading deadline before replacing the root. A changed
leading heartbeat or StartToClose deadline needs a new physical wake
for a running single-attempt eager replica. An unchanged queued deadline
or a mutation without the root needs none. Existing standby queue handling,
attempt admission, conflict repair, validity swap isolation and reconnect
and divergence row checks remain in place. The earlier overdue-completion
fixture and retryable expiry changes are separate work.

Warm cases kept 30s heartbeat intervals and cold cases 55s. Single renewal
produced version 2/count 3 and both renewals version 2/count 4. All four
cold cases retained three physical timer rows, the second checkpoint and
unchanged CHASM rows and database record version across replacement.
Go to Rust closed 3.450 ms after the final due time and Rust to Go closed
2.470 ms after it. Both superseded deadlines passed while the activity was
still running. The final Heartbeat failure carried the latest checkpoint
and MaximumAttemptsReached. The same close time and outcome remained
stable at the 12s readback. This covers one eager attempt per job and
does not establish dequeue order, retryable expiry or longer stability.
