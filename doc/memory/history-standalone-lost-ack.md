# Standalone delivery after a lost Matching acknowledgement

Separate from the unsent barrier and ordinary pending backlog. Only the disposable Actions Matching overlay changes: bypass forwarded sync probes, run the first primary AddActivityTask normally, then substitute Unavailable for asynchronous success. Require a retry before stopping History. Block further primary writes until the replacement has also attempted dispatch.

Before and after replacement require the same physical transfer paired to the logical dispatch, plus one unchanged Matching row (store, physical queue, pass, ID and bytes). Release to real Matching and require asynchronous replay and two persisted deliveries for the same root/run/stamp before polling. Distinct SQL primary keys do not require different numeric IDs across partitions. Reuse the pending suite's PID, public poll, bounded duplicate poll, completion and committed LastAttempt checks.

## What duplicate detection proves

The PostgreSQL trigger records inserts and byte-changing LastAttempt updates. Exactly three committed snapshots must show scheduled, started and completed, retaining the same nonempty start request ID and poll start time through completion. This alone cannot detect a second worker receiving the same token without a state change.

Independently, while the first task is still started, `second-worker` polls the same logical queue once with a three-second deadline. Any nonempty token fails, even a byte-identical replay. A tokenless response or DeadlineExceeded is allowed; other errors and parent cancellation fail. This does not establish that every partition was polled, that both rows were consumed, or that no later or concurrent duplicate could occur. No post-completion poll or physical cleanup assertion is made.

## Verified base

Actions run 52124102755 passed at f8c236d5df22a542eda3dc8ee2d269b1391fc808. The all-Go column exercised three Go restarts; the Rust History column exercised Rust restart, Rust to Go and Go to Rust with Go peers. All six cases required the two durable rows before pickup, no second token in the bounded public check and one committed start and completion. This models a lost success response, not a network outage.

For M2, apply f8c236d5d after the corrected unsent fixture 6d04e1099 and take this final note. The separate partition-targeted and post-completion extension is not part of this evidence or pick.

## Combined History verification

At `75321e829`, Actions `52175295181` passed all six cases (artifact `18001698725`). Three Go restarts, a Rust restart and both cross-implementation replacements preserved the original transfer and one Matching row before release. Replay produced two durable rows before pickup. Each run recorded one committed start and completion, the expected result and no second token during the three-second public poll. Pending backlog `52175295214` and unsent transfer `52175295173` passed with the same shared helpers. Physical drain, partition-targeted polling and post-completion redelivery were outside this run.
