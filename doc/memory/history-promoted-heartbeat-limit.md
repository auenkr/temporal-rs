# Promoted heartbeat retry: second attempt reaches its limit

Base `e0a72079b` completed the replacement immediately. Delta `22075ead5`
leaves it idle. Single Actions run `52156810221` passed both swaps with Go
`6f1263af4e13f70502187053004d4680d582e043` and disposable PostgreSQL.
Only standby History swaps. Both retained the two checkpoints and three
physical timer rows before promotion. Times below are UTC, 2026-12-27.

| Swap | Job | Attempt 2 start | Due | Closed |
|---|---|---|---|---|
| Go → Rust | 161280278130 | 19:15:36.211743171 | 19:16:31.211743171 | 19:16:31.214977149 |
| Rust → Go | 161280278289 | 19:18:17.931718612 | 19:19:12.931718612 | 19:19:12.934007437 |

Go retains the previous attempt's complete time on pickup. Use the running
phase and current/started stamps to fence timers rather than interpreting
that timestamp as completion of attempt two. Arm the new heartbeat timer on
nonduplicate pickup. The 55 seconds start from pickup, not checkpoint two.

Both receivers saw started stamp 1 during backoff and 2 after pickup. The
replacement carried checkpoint two and was still running five seconds before
expiry. The exact terminal failure was Heartbeat with checkpoint two, caused
by the first Heartbeat timeout without details, with MaximumAttemptsReached.
Close time and ordered CHASM rows were stable and no further worker token
was observed for 12 seconds. This does not measure internal enqueue counts,
renewal on attempt two, further attempts, or reverse replication.

## Timer stamp versus worker stamp on M2

Actions 52293609262 at b95d78996 passed the focused Rust regression
heartbeat_timer_uses_current_stamp_after_running_options_change and
the temporal-history format check. No promotion matrix was repeated.

The promoted runs only saw equal stamps after pickup. The extra timer
guard in 22075ead5 would change behavior for a valid running state.
Pinned Go 6f1263af4e13f70502187053004d4680d582e043 allows a running
options change (chasm/lib/activity/operator_commands.go, lines 117–119).
It increments Stamp and reissues timers using that stamp (attempt.go,
364–389). StartedStamp stays with the worker. tasks.go lines 221 and
287 compare timer stamps against Stamp. activity.go lines 633–641
check worker tokens against StartedStamp with legacy zero support.

The Rust regression models the persisted stamp split directly. It
advances Stamp to 2 while StartedStamp remains 1, rejects a due stamp-1
timer, accepts a heartbeat with worker token 1, then expires the new
stamp-2 timer. Requiring timer equality with StartedStamp would strand
the activity. Keep the existing M2 predicate. This test exercises timer
consumption, not a running options RPC or a full cross-owner import.
