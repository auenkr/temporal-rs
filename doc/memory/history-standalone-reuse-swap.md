# Standalone stale task after ID reuse

Separate from lost acknowledgement. Retain an unpolled task, cancel its run and explicitly allow duplicate ID with a fresh request, queue and input. Require both durable component references (same namespace, ID and stamp 1, different runs) before and after History-only replacement. Check direct History validity false/true, bounded retired queue silence, latest scheduled pointer, fresh pickup token and result, explicit old cancellation and run-scoped attempt audits. Different queues isolate which dispatch a worker can see. Silence does not establish physical removal.

Paired Actions evidence pending. Rust source currently treats a different request as an unsupported conflict even for closed runs.
