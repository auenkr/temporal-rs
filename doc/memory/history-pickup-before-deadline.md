# Pickup wins before the inherited wake

The mutable-state test calls expiry after pickup but does not cross owners.
The waiting swap has no pickup until after closure. Neither proves that the
original physical wake reached a replacement owner after successful pickup.

Separate from waiting swap `52135386007`, based on `9edc1433e`. Both legs
of earlier `52133891984` reported logical=1 physical=0 using the unrounded
selector. Keep exact shard rounding and match the positive physical task ID
on both sides of replacement. Swap History while Scheduled, then poll only
in the last four seconds of the original 40-second window. Require Started
before the deadline, no observer marker yet, then one successful pure timer
return matching run and original task ID in the replacement's log. Require
unchanged attempt, start time and transition count, no timeout or failure,
and terminal completion with the same worker token.

Actions instruments only the disposable checkout after checking the Go pin.
Observers emit synthetic run and task IDs after successful executor return;
no timer is injected or delayed. Missing delivery fails the observation even
if the activity survives: Go can best-effort delete cached physical wakes
(`go/service/history/workflow/mutable_state_impl.go:7871`). Distinguish
that result from an incorrect timeout. This tests ownership change before
pickup, not a second change after pickup.

## Verified scope and M2 handoff

Actions `52135620320` at `8fd7c95a7` passed both Go → Rust and Rust → Go.
Each replacement observed the original physical wake after pickup, retained
Started on attempt one with unchanged transition count, and accepted the
original token for completion. The observer checks one matching return at
the observation point, not the absence of all future redelivery.

No additional production pick beyond `70082286e`. Layer the fixture delta
`9edc1433e..8fd7c95a7` on the corrected waiting swap. Keep the reusable
workflow's observer hooks and exact marker gated by `pickup_before_deadline`
with `schedule_to_start` and `timeout_takeover` true. Leave the observer off
for the no-worker terminal checks; do not copy the branch push trigger.
