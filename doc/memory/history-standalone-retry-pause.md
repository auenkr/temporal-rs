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
Started-worker pause, initial dispatch pause,
nonzero jitter and schedule-to-start timer recreation are outside this slice.

## Pre-deadline resume

`t3/history-standalone-retry-early` from `9cf8e4f42`, tested at
`596e58f6f6346bb29b3eee97b7df369f96c552a7`. Actions `52131235396` passed
4/4 for `RETRY_OUTCOME=early`: Go→Go `161198353259`, Go→Rust `161198353153`,
Rust→Go `161198353320`, Rust→Rust `161198352735`. No runtime delta required.

After three quiet seconds on the new owner, resume and replay both operator
IDs. Describe and SQL retained the original failure completion +40s deadline,
not resume +40s. Stamp/started stamp moved 2/1 → 3/1 → 4/1 → 4/4. Both mixed
jobs resumed more than 35s before due. The worker saw the exact original
schedule time; pickup followed it by 14.4ms Go→Rust and 3.8ms Rust→Go (observed,
not a latency guarantee). A second poll stayed quiet for five seconds while
attempt 2 was open, covering the duplicate at +2s. Stamp 3 was rejected, the
real token exhausted the policy, and a further five-second poll was quiet.
This checks delivery, not physical queue deletion or a race at the deadline.
