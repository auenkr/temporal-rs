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

Go control `52284970182`, job `161694085790` at `5a1c4fe0c`, isolated
the first difference to same-ID termination. Only the root last-update
transition advanced from 6 to 7. Distinct-ID rejection, stale completion and
poll retained 7. Rust's Duplicate path released the lease without persisting.
For termination and pending reset replay, update only the root metadata and
persist without closing again. Require reset replay 3→4 and termination 6→7,
all other metadata fields equal, root data and children byte-identical, then
exact row stability after each rejected request, polling and final Describe.
