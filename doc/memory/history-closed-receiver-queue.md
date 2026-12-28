# Closed activity receiver integration queue

Reviewed against `3caaae9cc`. These changes are queued. The combined receiver has yet to run.

1. Restore the closed-fork comparison from `763999051` with its formatting through `92ecfb737`. Port the `9217cccf9` closed-to-closed snapshot guard with the existing `WorkflowExecutionState` import. The current guard rejects every closed incumbent. Require the authoritative terminal Outcome and retain the prohibition on reopening.
2. Apply the same-run timeout changes from `92ecfb737..c8f089125` selectively. Skip the `Phase::TimedOut` readback arm already present. Preserve the current snapshot validation, release both leases before SyncWorkflowState, disable recursive repair and check transition coverage before acknowledgment. Merge the namespace workflow and divergence selectors with existing cases.
3. Keep different-run resolution from `92ecfb737..991fb9192` separate. Retain `Phase::Terminated` alongside `TimedOut` and keep the local ALLOW_DUPLICATE path intact. The two source ranges insert different status arms at the same location. Recheck both same-run winners, the earlier closed-fork controls and the different-run cases together.

Actions `52129057722` passed all four comparison jobs at `e20019752` with Go as the only timer source. `c8f089125` adds only the evidence note. The run covers cancellation winning by snapshot and timeout winning by a higher-owner mutation repaired through SyncWorkflowState. It does not establish Rust timer generation or combined receiver behavior. The all-Go cancellation winner uses a scoped timer delay. Preserve the separate databases and stale-frame checks.
