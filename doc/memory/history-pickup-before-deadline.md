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
pickup, not a second change after pickup. Both directions pending.
