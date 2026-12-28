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
