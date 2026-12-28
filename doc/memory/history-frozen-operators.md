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
option changes are not covered.

## Combined verification outside the frozen candidate

On `d1f285999`, Actions 52229808911 passed all seven jobs. The four owner
pairs verified paused options and reset. The three other paired jobs covered
direct polling, physical deletion and old-token rejection after ID reuse.
Initial run 52229010566 stopped three Rust operator jobs at rustfmt. The
only correction was the formatter's multiline TerminatedFailureInfo layout.

The combined branch retains the explicit Poll before Start, Delete after
Describe and one activity_execution helper for Describe and mutate_standalone.
The latter preserves active ownership checks and maps a missing lease to the
CHASM activity error after deletion. Terminate remains a separate stub in
this revision. These are focused comparisons, outside the strict 79 methods.

## Reset and early resume on the promotion branch

[Actions 52235797904](https://github.com/auenkr/temporal-rs/actions/runs/52235797904)
passed all 15 jobs at `65cda14ce`. The runtime and eval fixtures match
`1fb87fa38`. Only the two workflows changed. The operator caller now requests
reset and early resume in a separate matrix, with each of Go and Rust as
both initial and replacement owner. The original four paused-options cases
and the Poll, Delete and stale-token reuse comparisons also passed.

All four reset jobs required one reset dispatch, a fresh start and no duplicate
through the original deadline window. All four early jobs required the original
schedule, stamp 4, exhaustion and stale-token and duplicate-poll rejection.
The workflow checks the ownership marker for each pair. The default cancellation,
exhaustion, heartbeat and pickup matrices retain their selectors. No separate
reset or early workflow was dispatched. This run did not exercise passive
promotion, pickup expiration or heartbeat renewal.
