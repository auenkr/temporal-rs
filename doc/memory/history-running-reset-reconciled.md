# Running standalone reset on M2

Base `ee8288075`. Reconciled the running delta from `d12e29aa3..15b577406`
and the two pending timeout controls through `f150837d4`. Keep M2's shared
lease, ownership checks, duplicate suppression, paused options and pickup
expiry. Return WriteResult through the worker path so heartbeat distinguishes
pending reset from cancellation. Reset overrides backoff on failure or expiry,
while successful completion and acknowledged cancellation keep their checkpoint.

The running_reset comparison uses four History owner pairs per outcome,
each with heartbeat retention and clearing. It covers initial eager failure,
completion, cancellation, StartToClose and renewed Heartbeat expiry. The
heartbeat expiry case uses maximum attempts one. Repeated resets, option
restoration and deferred pause are outside this evidence. Drop the isolated
push trigger on integration. Existing operator callers keep their selectors.

## M2 seven-route integration

Source comparison against `ee8cbd1b6` from common base `ee8288075` found
two shared files and no textual conflicts in Git's three-way merge. Once
verified, pick `3226fdda1` after M2's `cc5085c19`. Exclude `26e9a6d12`
which only starts the isolated comparison. Do not reapply the original reset
stack or termination patches.

- In `handler/standalone.rs`, keep the explicit Terminate route through
  standalone_operator and the empty stub invocation. Only the worker path
  consumes WriteResult to distinguish reset and cancellation on heartbeat.
- In `workflow/mutable_state/standalone.rs`, preserve Terminate replay before
  the closed-state guard, idle admission, failure payload and Terminated status.
  Keep ResetRequested expiry, heartbeat renewal and cancellation precedence.
- The shared engine mutation still suppresses Duplicate writes. No overlap
  in the retry workflow, fixtures, retry scheduling or unit tests.

Actions `52277557670` targets `26e9a6d12` on the earlier base. It cannot
establish behavior for termination during a pending reset or for the merged
seven-route tree.
