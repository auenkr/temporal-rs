# Pausing a persisted standalone retry

`t3/history-standalone-retry-pause` from `8ecf3545c`, tested at
`a33efc67394b1b352ca622733d298fcad2731221`. Actions `52127864291` passed
12/12. Pause jobs: Go→Go `161187526846`, Go→Rust `161187526828`, Rust→Go
`161187526887`, Rust→Rust `161187526718`. All four cancellation and four
exhaustion controls passed. Rust jobs checked formatting, four standalone
retry unit tests and the locked server build. Only History swaps; Go peers
at `6f1263af4e13f70502187053004d4680d582e043`, disposable PostgreSQL.

Use `standalone_retry` with `RETRY_OUTCOME=pause`. The pinned Go Frontend
rejects standalone operator commands by default (job `161184365687`); set
`history.enableStandaloneActivityOperatorCommands` only in the pause fixture.
Rust History previously stubbed both RPCs. For a scheduled retry, persist the
pause request and bump the stamp without advancing the count. Resume at the
later of dispatch time and now, with another stamp bump. Retain the last pause
request ID across resume so delayed replay cannot re-pause the activity.

The issuer paused before shutdown. Both owners described paused attempt 2
with the prior failure but no public retry interval or next dispatch time.
SQL retained the 40s deadline and stamp/started stamp 3/1 through deadline
+7s, including the duplicate physical timer at +2s. No delivery in that window.
Resume scheduled inside the RPC interval, not another 40s later. Replaying
both operator IDs still yielded one attempt 2 with token and SQL stamps 4/4.
The prior token while paused and forged stamp 3 after pickup were rejected;
the real token exhausted the policy, then replay failed and a 5s poll was quiet.

Bounded single-poller check, not a global failover or concurrent pickup race.
Early resume is unit-tested only. Started-worker pause, initial dispatch pause,
nonzero jitter and schedule-to-start timer recreation are outside this slice.
