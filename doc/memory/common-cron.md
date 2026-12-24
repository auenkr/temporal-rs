# Cron reference liveness

Seed 515046747131 stalled in the numbers generator in main run 51504674713.
The per-generator SIGQUIT in run 51510498778 located the loop in
robfig/cron v3.0.1 SpecSchedule.Next at dayMatches. The Go time value
0xec68e3120 is midnight on 2011-12-29 in Pacific/Apia. That zone skipped
the next civil day. Adding one calendar day can return the same midnight.

The reference runs the original Apia input in a separate Go process when
the five-year window can reach the missing day. If SIGQUIT after two
seconds confirms a stuck SpecSchedule.Next, the generator logs the original
spec and timestamps. It resumes the Go search one second before the jump,
keeping the original five-year horizon, comparison input and clock. This
is an explicit divergence from Go's infinite loop. All other errors fail
the job. Four additional cases check Dec 29, Dec 30, Dec 31 and Saturday.
Rust tests the transition directly. The first valid local
midnight after the 29th is December 31, and December 30 next occurs in 2012.
The pinned Go module and its dependencies remain unchanged.

### Reproduction and evidence

The original input is `TZ=Pacific/Apia ? */40 13 ? ?`, scheduled at
`1324214523319236987` Unix nanoseconds with now `1324220464313597039`.
The first matching local midnight is January 13, 2012 in UTC+14.
The Rust regression checks the UTC instant and 2,141,936 seconds of
rounded backoff. Replay the Common compatibility workflow with seed
`515046747131` to include the original case in the Go comparison.

Job 159223110544 on 502e171a compared 425,765 direct Go rows and four
resumed references. The four two-second timeouts were the original case
and the three December schedules for the 30th, the 31st and Saturday.
The adjacent December 29 case returned directly. The workflow summary
lists each resumed input separately. A resumed comparison confirms Rust
agrees with the next real Go occurrence after the skipped day. It cannot
establish that the unmodified Go call would ever return.

## StatsD reference race

The other failure of Common compatibility on main (run 51534433467) was not a difference between Go and
Rust. The cause and the fix are in [common.md](common.md): sockets of finished cases stay open, so that no
later case gets their port. The comparison is as strict as before. Run 51538711014 compared 100 StatsD
cases with an equivalent fix and found no difference. The race was rare (1 of 100 cases in one run), so
that run shows that the fix works in general, not that the race can never come back. If a case has
`tally.internal.*` gauges without its own prefix again, look at the ports first.
