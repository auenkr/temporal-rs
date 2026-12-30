# A newer sticky assignment during an outstanding query

Enable GATEWAY_STICKY_REASSIGN=true alongside the [cache cleanup controls](frontend-gateway-sticky-cleanup.md).
Each original Frontend and History combination runs two additional workflows
on private queues. The raw worker holds the first sticky query token after
the HTTP caller sees 504 at 750 ms. The History dispatch has a separate
four-second window. A signal schedules a new workflow task on the original
sticky queue. Complete it with the same queue or a different one, always
retaining the four-second timeout.

Require a larger started event ID and match that ID, the assigned queue
and timeout to the PostgreSQL execution row. Poll the normal queue and
every distinct sticky queue concurrently. Before the four-second window
ends, require a fresh query to reach the new assignment, round-trip the
phase-specific answer and verify the SQL binding. After four seconds plus
500 ms from initial delivery, require the obsolete answer to return
NotFound. Repeat the routing and SQL observations immediately and after
the existing cross-implementation History replacement. No explicit reset
or subsequent workflow task intervenes on these runs.

The test compares the two implementations with separate expectations for
the cached route after timeout. A passing comparison can expose a routing
difference. Matching stays Go and the application worker uses the public
workflow service. This test does not cover bound sessions, simultaneous
task completion at the exact timeout boundary or Rust Matching.

## Results

[Actions 52662797926](https://github.com/auenkr/temporal-rs/actions/runs/52662797926)
at 55e3347b3 passed the paired assertions, prior controls and formatting.
[Artifact 18205077345](https://github.com/auenkr/temporal-rs/actions/runs/52662797926/artifacts/18205077345)
contains the four traces. For all eight races the worker received the old
query in 2–8 ms. The exact pinned HTTP 504 body arrived in 751–754 ms.
The new binding was confirmed in SQL at 800–826 ms and a successful query
and SQL reread completed at 1137–1174 ms, within the four-second window.
All eight obsolete submissions returned NotFound.

| Original History | Assignment | During old dispatch | After timeout | After History replacement |
| --- | --- | --- | --- | --- |
| Go | A to A | A | normal | A |
| Go | A to B | B | normal | B |
| Rust | A to A | A | A | A |
| Rust | A to B | B | B | B |

Both Frontends produced each row. All 40 SQL observations matched. The
last completed workflow task started event advanced from 3 to 7. Event 7,
the newer queue and the four-second timeout remained present throughout
the subsequent reads. Go's old timeout cleared the cached binding even
when the worker had since established a newer one. Rust kept the newer
assignment, including when only the task generation changed. This is an
intentional routing difference under the existing stale-reset guard.
No runtime changes were made.
