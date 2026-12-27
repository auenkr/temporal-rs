# Insufficient retry budget after standalone timeout

Original `52122741538` at `b4bee6274` predates the admission fix. Corrected
jobs use the shared M7 dispatch without a swap. Existing workflow-activity
expiration probes and the Rust equality unit test do not cover this paired
standalone API path. Actions evidence pending.

Attempt one times out after six seconds (heartbeat with checkpoint, or
start-to-close). A ten-second retry delay exceeds the remaining portion of
the fourteen-second schedule budget despite a two-attempt policy. Require
closure before the overall deadline, no retry schedule and retry state Timeout.
Pinned Go `applyTimedOut` records the actual per-attempt timeout as LastFailure
but reports ScheduleToClose with the insufficient-budget message as outcome.
Both include the checkpoint if present and neither has a previous cause.

Reject late completion, poll the unique queue from before the rejected due
time until five seconds past it, then compare the terminal projection and
persisted CHASM rows. This is a bounded delivery observation, not proof of
permanent absence. No ownership swap or failure-driven retry is exercised.
