# Non-eager Matching pickup → renewal takeover

Isolated from pending `1b32d3b12` (`52128199725`), not part of the verified
eager or budget handoff. Two independent directions, pinned Go peers. No
eager start, synthetic timer insertion or swap during retry backoff.

Require the first Matching token and Started attempt before stopping History.
Check both executables, unchanged CHASM rows and the original started time
with zero heartbeats after replacement. Renew using the original token at
least twelve seconds after pickup, before the forty-second heartbeat expires.
Three seconds past the original deadline, verify the same attempt is running
with one checkpoint before the renewed deadline. Retain retry due time,
stamp-two Matching pickup, checkpoint, exhaustion/cause, stale-token and
bounded duplicate checks. Observing the window does not prove physical
execution of a stale timer if the backend removed it. Actions pending.

## Restart during backoff with a different second checkpoint

The earlier renewal run `52128976557` passed both mixed directions on
`442e3110d`. Use that as the base, including the existing Matching timer
fix `38ad53006` on `d008686d6`, not the separate eager-only reset branch.
No new production change was needed. `t3/history-non-eager-backoff` reuses
the same workflow and timeout retry comparison with `non_eager_heartbeat`
and `timeout_takeover` together. Actions `52158633472` passed 4/4 on
`0806fff9dfda34c1b1f62360683b1ffa34e4ab07`: Go→Go `161286077996`, Go→Rust
`161286078030`, Rust→Go `161286077819`, Rust→Rust `161286078226`.
Pinned Go `6f1263af4e13f70502187053004d4680d582e043` peers, disposable
PostgreSQL, locked Rust server build, formatting and five focused tests.

Each pair checks real Matching pickup after Scheduled without an eager task,
including one-attempt heartbeat and two-attempt no-heartbeat controls. On
the two-attempt heartbeat run, allow six seconds to expire after checkpoint
one. Stop History during the 40s backoff, decode LastAttempt (2/2/1), and
verify the replacement executable, unchanged CHASM rows and exact deadline.
The stamp-two poll inherits checkpoint one. Record a different checkpoint
with that token and require heartbeat count two. At natural exhaustion both
Describe LastFailure and Outcome must carry the second checkpoint only on
the outer Heartbeat timeout; its prior timeout cause carries no details.
Stale completion returns NotFound without changing rows and a five-second
poll observes no extra delivery. No namespace promotion or cross-cluster claim.

## M2 combined backoff check

Actions 52298156262 passed at f29860bb5 across Go → Go, Go → Rust,
Rust → Rust and Rust → Go. The manual caller defaults to replacement
during persisted backoff. Set renewal_swap=true for the earlier pickup
boundary instead. Each backoff job required unchanged persisted state
and deadline, inherited checkpoint one at replacement pickup and a
distinct second checkpoint on terminal timeout with a clean prior cause.
Stale tokens returned NotFound and no duplicate was observed. The M2
runtime was unchanged. This comparison excludes promotion and reset.
