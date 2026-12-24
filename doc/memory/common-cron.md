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
