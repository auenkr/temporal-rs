# First delivery after batch Worker takeover

The original live comparison proved a resumed cursor and exactly one signal
per target but could not exclude a lagging heartbeat after all effects.
This extension uses an Actions-only overlay in the pinned Go Frontend.
It applies only to the isolated signal name and identity. Select the last
run from the same ordered visibility query before starting the job. Hold
its first signal at Frontend entry, before forwarding to History. That call
can only return its context error, even if the barrier is later released.

Require an observed blocked request and a partial persisted checkpoint,
kill Worker, wait for the blocked request to abort and read the held run's
history while no Worker is running. Require a start and zero signals.
Release the gate before starting the replacement. Correlate the two
attempts by workflow ID, run ID and deterministic request ID and require
that ID in the sole signal event. Attempts are attributed by exclusive
process windows, not by signal identity (both use the same identity).
Other targets retain exactly-once outcome checks, not first-writer claims.
Preserve the original two-item paging overlay, cursor, attempt, service,
count, identity and dual replay gates. No production files change.

Actions 52222810935 job 161492463577 passed at 75d83c4d1 in both
Go → Rust and Rust → Go. Each reported blocked=1 outage=0 replacement=1
linked=true, token=matched attempt=2 pages=8 targets=15 duplicate=0
skipped=0. Apply 75d83c4d1 after 36ede9082 for this fixture.
