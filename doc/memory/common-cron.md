# Cron reference liveness

Seed 515046747131 stalled in the numbers generator in main run 51504674713.
The per-generator SIGQUIT in run 51510498778 located the loop in
robfig/cron v3.0.1 SpecSchedule.Next at dayMatches. The Go time value
0xec68e3120 is midnight on 2011-12-29 in Pacific/Apia. That zone skipped
the next civil day. Adding one calendar day can return the same midnight.

The reference shifts Apia samples whose five-year search window could
include that date by six years, preserving the cron spec, random stream,
and case count. Rust tests the transition directly. The first valid local
midnight after the 29th is December 31, and December 30 next occurs in 2012.
The pinned Go module and its dependencies remain unchanged.
