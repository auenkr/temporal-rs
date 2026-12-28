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

## Successful second pickup across backoff restart

`t3/history-non-eager-success` from `c77531277` reuses the preceding controls
and replacement heartbeat with `retry_success: true`. Actions `52160590098`
passed 4/4 at `f69573fca2a7e03d444715afd1daece6d2775656`: Go→Go `161292344855`,
Go→Rust `161292344926`, Rust→Go `161292344615`, Rust→Rust `161292344896`.
No additional Rust change. Attempt two completes before its renewed six-second
deadline. Immediately and after expiry, Describe must report Completed, attempt
two, the exact result, checkpoint two with its original recorded time, and
the prior timeout as LastFailure. Poll through the deadline plus five seconds;
neither token can complete again (NotFound), and the CHASM rows stay identical.
Final mixed observations were 5.22s after due for Go→Rust and 5.16s for Rust→Go.
This checks visible effects, not whether a physical timer callback ran or was
removed. The History restart is during backoff, not after completion.

## M2 successful retry

Actions 52309138533 at 5543ca0fd passed all four owner pairs with
retry_success=true. This option selects replacement during backoff even
if renewal_swap is set. The manual default still checks exhaustion.
Each job preserved the exact result, second checkpoint, prior failure
and CHASM rows at least five seconds past the renewed deadline. Both
stale worker tokens returned NotFound and the poll observed no duplicate.
The observation window does not establish whether the timer executed.

## Explicit non-retryable failure after replacement renewal

`t3/history-non-eager-failure` from `ac7e058a0` uses the same backoff and
terminal observation path with `retry_failure: true`. Actions `52162414291`
passed 4/4 at `88fec623d8ec4b9b68ea2c90d6f1e6bf09148283`: Go→Go `161298197032`,
Go→Rust `161298196794`, Rust→Go `161298197021`, Rust→Rust `161298197091`.
No Rust change required. After the second Matching pickup and renewal, the
worker reports a non-retryable Permanent failure with nested Validation cause.
Pinned Go and Rust both return NonRetryableFailure rather than MaximumAttemptsReached
even though attempt two is the last allowed. LastFailure and Outcome preserve
the worker chain exactly, replacing rather than nesting the prior timeout.
Checkpoint two remains separate. Both mixed owners retained identical CHASM
rows through about 5.15s past renewed expiry, rejected late completions with
both tokens as NotFound, and delivered no extra task. This bounds observable
timer effects; it does not establish that a stale callback actually executed.

On wip/m2-seven-routes the manual retry_failure input takes precedence over retry_success and renewal_swap. All three default to false. The Go fixture matches 88fec623d. The four results above cover that source revision.

## Retryable worker failure on the last attempt

`t3/history-non-eager-retryable` from `f13beea8f` uses the same worker
failure comparison with `retry_failure: true` and `retryable: true`.
Actions `52164132072` passed 4/4 on the first run at
`8c4e4847f95e88ad6cbaf53975f22e886dcbd034`: Go→Go `161303696921`, Go→Rust
`161303696872`, Rust→Go `161303696867`, Rust→Rust `161303696578`.

Only the worker's NonRetryable bit changed. Permanent is a type label, not
on the policy exclusion list. Both implementations return Failed with
MaximumAttemptsReached instead of NonRetryableFailure. LastFailure and Outcome
retain the exact Permanent → Validation chain without the prior timeout.
Checkpoint two stays separate. Go→Rust and Rust→Go observed unchanged CHASM
rows 5.18s and 5.21s past renewed expiry respectively, NotFound on both late
completions and no extra delivery. No proof of physical callback execution,
no runtime changes and no namespace promotion.

On wip/m2-seven-routes the manual retryable option also enables retry_failure and selects takeover during backoff. The source run covers the identical Go fixture at 8c4e4847f.

## Worker-provided delay before final pickup

`t3/history-non-eager-delay` from `7cfe0e93d` reuses non-eager takeover
and completion with `worker_delay: true`. Run `52166134467` passed 4/4 at
`1cf00ed3a7a7ead9859a4d1342e84813aa8ae475`: Go→Go `161310155480`, Go→Rust
`161310155090`, Rust→Go `161310155318`, Rust→Rust `161310155532`.

After checkpoint one, the first Matching worker reports a retryable Transient
failure with NextRetryDelay 20.25s instead of waiting for heartbeat expiry.
With History stopped, SQL LastAttempt shows WorkerOverride, count/stamp/started
stamp 2/2/1 and dispatch exactly 20.25s after completion, not the 40s policy.
Restart preserves the rows, failure, interval, deadline and checkpoint. Stamp-two
Matching pickup reported that exact scheduled time and started 12.54ms after
due for Go→Rust, 3.29ms for Rust→Go (observations only). After a second
checkpoint and successful completion the result and CHASM rows survived
through the later of renewed heartbeat expiry and the unused policy deadline
plus 5s. Neither token could complete again; no extra task arrived. No Rust
change required. This covers a positive shorter override, not option updates,
longer delays or promotion.

On M2, selecting worker_delay enables backoff takeover and successful completion. The explicit failure options retain precedence. The fixture matches 1cf00ed3a, which is the revision covered by the four results above.

## Worker delay beyond schedule-to-close

`t3/history-non-eager-delay-budget` from `13127fb50` reuses the non-eager
fixture with `worker_budget: true`. Run `52168367747` passed 4/4 at
`6d5ea6c43dc25e3f560c1d0af94cdba890f40602`: Go→Go `161317374782`, Go→Rust
`161317375142`, Rust→Go `161317375069`, Rust→Rust `161317375123`.

After real Matching pickup and one checkpoint, attempt one of two reports
Transient with NextRetryDelay 25.25s. The ordinary 10s policy would fit the
20s schedule-to-close window; the override cannot. Go `HandleFailed` calls
`tryReschedule` then `TransitionFailed`: status Failed, retry state Timeout,
no next attempt or interval. Unlike timer-driven budget exhaustion, both
LastFailure and Outcome retain the worker failure including its explicit
delay, not a ScheduleToClose timeout failure. The checkpoint stays separate.

Restart History **after closure** and verify the executable and terminal state
before policy due. Both mixed owners preserved the checkpoint timestamp,
failure, closure and CHASM rows, returned NotFound for late completion and
delivered nothing through rejected dispatch +5s. No Rust change needed.
This does not exercise exact deadline equality or namespace promotion.

### M2 integrated worker budget

[Actions 52343560362](https://github.com/auenkr/temporal-rs/actions/runs/52343560362) passed all four History pairs at 3b90f0646. The manual worker_budget option takes precedence over other non-eager modes. Each job required Failed with retry state Timeout, the exact worker failure and separate checkpoint, no delivery through rejected dispatch plus five seconds, and unchanged rows after stale completion returned NotFound. Replacement occurred after closure.
