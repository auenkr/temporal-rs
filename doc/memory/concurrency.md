# CHASM concurrency limiters

History routes Batch and Wait by namespace ID and business key, with
the same shard hash as workflows. The persisted archetype is the FarmHash
fingerprint of flowcontrol.concurrency_limiter. It has its own current
execution pointer. The root is at the empty path and contains a
ConcurrencyState. There are no workflow events. An empty version history
requires a transition history for persistence to find the last write version.

Only a reservation can create the execution. A batch processes config
updates in version order (highest version wins), then releases, commits,
cancellations and reservations. Keep owner padding aligned when merging
multiple calls. A duplicate reservation does not extend expiry. Expiry
compares whole seconds with strict less-than. Committed slots do not expire.

When the last free slot is taken, generation increases and wake state
resets. Wait retries older generations internally and holds future
generations. A poll deadline returns the current generation and zero
tokens. Higher priorities have smaller numeric values. Each wake stage
doubles the token budget. Timer tasks use the limiter archetype and the
singleton logical task flowcontrol.concurrency_staged_wake.

Use the concurrency_slots scenario of evals.yml with iterations=1. It
connects directly to the History listener on port 7234. The first run
51602523036 on the fixture alone passed with Go History and reached
UNIMPLEMENTED with Rust History. ReserveAndCommitSlot and CheckSlotAvailable
are also available for the ReleaseLimiter transfer task comparison.

Run 51604515038 passed bidirectional slot persistence and full-limiter
timeout in all eight configurations. The added competing waiters in
51606389646 exposed a different issue. Rust priority 100 timed out even
though priority 1 woke. Shard TaskKeys::assign rounds physical timer keys
up by at least one millisecond relative to the logical millisecond bucket,
and can move them farther to stay ahead of the read cursor. A strict
timestamp equality check discarded the staged wake. Compare the current
logical deadline against the physical visibility upper bound, retain
the current-run guard, and never execute before the actual deadline.
The same rule applies to callback timers.

The rounded-key repair passed 16/16 slot iterations in 51608374569.
After switching the stale-key guard to full timestamp precision, the
same staged wake and slot persistence scenario passed all eight service
configurations in 51610102412 on 4adfdff2.
