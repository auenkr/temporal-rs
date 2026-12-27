# Standalone stale task after ID reuse

Separate from lost acknowledgement. Retain an unpolled task, cancel its run and explicitly allow duplicate ID with a fresh request, queue and input. Require both durable component references (same namespace, ID and stamp 1, different runs) before and after History-only replacement. Check direct History validity false/true, bounded retired queue silence, latest scheduled pointer, fresh pickup token and result, explicit old cancellation and run-scoped attempt audits. Different queues isolate which dispatch a worker can see. Silence does not establish physical removal.

Run 52129078509 job 161191417335 failed compilation only: `storedRun` collided with the handoff fixture type. The corrected helper is `storedReuseTask`. No runtime evidence from this run. The independent eager-token branch does not contain this helper.

Run 52129887888 at 8e36b25df reached Go restart with both stored references validated before the swap. After restart the new queue printed an empty decoded task. The old single-hex decoder could not distinguish zero rows from multiple newline-separated rows. Diagnostics now print physical keys, counts and decoded references individually, retaining the exact one-row gate. The Rust start fix from the independent eager-token baseline is a separate commit and cannot affect this Go control.
