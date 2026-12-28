# Termination during pending standalone reset

Base `212820d07` includes M2 termination. Commit `ce6f879d5` is the clean
replay of `3226fdda1`. Apply the reset delta once. Keep the branch push
trigger out of integration.

Pinned Go's TransitionTerminated admits RESET_REQUESTED. In
`go/chasm/lib/activity/statemachine.go`, applyTerminated records the request
ID and terminal failure without applying the deferred heartbeat clear.
Cancellation explicitly clears the flag. The termination fixture therefore
checks the original reset ID, unchanged clear intent and second checkpoint,
including its timestamp and total count, in addition to the terminal outcome.

The isolated selector covers retain and clear across four History pairs.
After takeover, check reset replay, conflicting reset, worker heartbeat flags
and no early replacement. After termination check same-ID success, distinct-ID
NotFound, stale worker completion NotFound, unchanged CHASM rows and no pickup
for the retry interval plus five seconds. This bounds the observation to the
initial eager attempt and this window.

## Initial Actions evidence

Run `52283114515` at `3fbf30eed` failed Go→Go clear `161687967860` and
retain `161687967972`. Clear reached terminal Describe with count two and
details present. The final raw CHASM comparison differed with no SQL error.
Its baseline precedes same-ID termination replay. The older predecessor
reuse comparison takes its raw snapshot after replay. Neither establishes
which operation changed these rows. Keep the original baseline and compare
metadata and data separately after replay, distinct termination, stale
completion and the quiet window. No Rust divergence established yet.

## Isolated Go control

`5a1c4fe0c` on `t3/history-reset-termination-go-control` selects only
Go→Go clear. This branch's workflow edits are diagnostic only. Compare
each stage to the initial post-termination snapshot, in order of same-ID
replay, distinct-ID rejection, stale completion, quiet poll and final
Describe. Log changed node paths and decode both metadata and data for
field comparison. The final byte equality gate remains in place. Hold
integration until the first discrepancy can be attributed.
