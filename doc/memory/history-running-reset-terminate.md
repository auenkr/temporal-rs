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
