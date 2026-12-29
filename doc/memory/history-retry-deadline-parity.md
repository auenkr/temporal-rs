# History retry deadlines at b4d3a0548

The [recorded clock joins](sdk-retry-clock.md) for [default 52549414875](https://github.com/auenkr/temporal-rs/actions/runs/52549414875)
show six on-time fresh retries without restart. All twelve starts after
same-language restart or swap were 33.98–38.98 seconds early. Each reused
the first transfer clock and stamp zero, including Go → Go. Replacement
History dispatched again. Multiple copies can share a clock, so the
specific Matching copy that won remains unknown.

At Go 6f1263af4, service/history/workflow/activity.go UpdateActivityInfoForRetries
and Rust workflow/activity.rs update_for_retry clear started state, save
the next scheduled time and increment the stamp only on attempt advance
with the option enabled. Rust workflow/mutable_state/activities.rs
schedule_activity_retry writes the resulting stamp into the retry timer.
The default is false on both sides.

Go service/history/transfer_queue_active_task_executor.go processActivityTask
checks stamp, pause, session binding and version. Rust engine/activity.rs
also filters already-started activities. That extra test cannot distinguish
the old transfer during backoff because started state has already cleared.
Neither transfer path compares now to the next scheduled time. For a fresh
start Go api/recordactivitytaskstarted/api.go and Rust engine/activity.rs
reject mismatched stamps, but a stamp-zero transfer still matches the
default retry. This explains why a correctly scheduled timer can lose.
The observations supply no evidence for a Rust-only deadline fix.

For a controlled mitigation, set system.enableActivityRetryStampIncrement
to true consistently on both History owners before creating the activities
and confirm stamp one in SQL before handoff. [Opt-in 52557626778](https://github.com/auenkr/temporal-rs/actions/runs/52557626778)
used the persisted timer for all six second attempts across swaps (three lanes
per direction), 4.373–9.239 ms after due. Both owners rejected the injected
stale start with Go Matching. Do not assume existing zero-stamp retries
are protected by enabling only the reader. Same-language opt-in restarts
and Rust Matching were not tested. No default or guard change is implied.

## Regression comparison

In Actions, pass the four producer clocks.json files to
`python3 evals/scripts/compare-retry-deadlines.py` in default none, same,
swap, then stamped swap order. Use the producer's full attribution checks
first. The comparison checks the exact lane matrix and recomputes offsets
and clock reuse within each arm. It compares dispatch kind, reuse and
earliness across arms without equating IDs across databases. The recorded
baseline should exit nonzero for twelve deadline violations with no
Go/Rust mismatch. A future on-time fresh retry in every lane should pass.
This is a consumer of existing evidence, independent of shared CI.

## Retained comparison verified

[Job 162700478456](https://github.com/auenkr/temporal-rs/actions/runs/52581841859/job/162700478456)
passed at d371cfbe0. The [manual workflow](../../.github/workflows/history-retry-deadline-evidence.yml)
pins the four archive IDs and SHA-256 digests. It reads only clocks.json
from each verified archive. It does not repeat service runs or reconstruct
the original log joins. Reruns require the producer artifacts to remain available.

The comparator exited 1 as expected. The 24 records yielded exactly 12
early reused transfers (default same and swap), 12 on-time fresh retries
(default none and stamped swap) and zero Go/Rust outcome mismatches.
The job passed because it reproduced the failures, not because default
deadlines were met. In a separate copy of the stamped swap, moving only
grgg failure to due minus one nanosecond and updating its delta produced
exactly two additional diagnostics, the deadline violation and the paired
outcome mismatch. The temporary branch push trigger was removed after verification.
