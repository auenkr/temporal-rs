# Standalone delivery after a lost Matching acknowledgement

Separate from the unsent barrier and ordinary pending backlog. Only the disposable Actions Matching overlay changes: bypass forwarded sync probes, run the first primary AddActivityTask normally, then substitute Unavailable for asynchronous success. Require a retry before stopping History. Block further primary writes until the replacement has also attempted dispatch.

Before and after replacement require the same physical transfer paired to the logical dispatch, plus one unchanged Matching row (store, physical queue, pass, ID and bytes). Release to real Matching and require asynchronous replay and two persisted deliveries for the same root/run/stamp before polling. Distinct SQL primary keys do not require different numeric IDs across partitions. Reuse the pending suite's PID, public poll, bounded duplicate poll, completion and committed LastAttempt checks.

This models a lost success response, not a network outage or physical cleanup guarantee. The duplicate poll is bounded. Verification pending; the earlier unsent run does not establish this case.
