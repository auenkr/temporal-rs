# Standalone operator comparison on be268a7e4

The routing audit found unconditional stubs. Reuse scheduled pause and
unpause from 98d157ec0 and reset from ea013d83c and d4b96c014. Do not
replace the frozen timeout or replica code. No prior standalone option
mutation was found. The comparison changes queue and priority during a
paused retry, replays the ID with a different queue after History restart,
resets with KeepPaused, waits beyond the duplicate timer, resumes onto the
new queue and checks stamp six, stale tokens and successful completion.

Scope: scheduled retry pause, zero-jitter resume, held reset and paused
queue/priority updates only. Running reset has separate prior picks. Timer
and retry-policy option changes, restore, workflow forwarding and running
option changes are not covered. Pending Actions verification.
