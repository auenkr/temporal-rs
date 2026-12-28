# Cancel after replay, before pickup

Independent of the partition extension. Reuse the verified lost-ack base through two durable deliveries and scheduled takeover. Before any poll, submit one run-specific public cancellation. Pinned Go `handleCancellationRequested` immediately applies Canceled when no attempt is in progress. Expect an empty success response, terminal close without a start, matching reason, and `Activity canceled` failure with requester identity and encoded reason.

Probe both accepted RPC queue names (even when equal) directly and the public logical queue once each, three seconds per poll. Reject nonempty responses, unexpected errors, substantive Describe changes or any additional committed LastAttempt snapshot. Empty or deadline proves no observed delivery in that call, not physical cleanup.

Baseline 52125871328 at bdf71b39c predates M7 scheduled cancellation. The follow-up merges M7 8ecf3545c with its Rust tree unchanged (production fix 072527c07). M7 run 52123306721 covered retry cancellation, not this pre-pickup replay case. Do not pick the comparison merge as a second production fix.

Baseline job 161181156740 and M7 comparison 52126138778 failed the first Go restart on full Describe equality after polling, still CANCELED. This does not establish Rust divergence. Strict diagnostic run 52126806475, job 161184144867 at 3aa0df128, found only `info.state_size_bytes` changed from 991 to 1017 (+26) after each of the original, replay and public polls. Outcome and all execution and CHASM columns were unchanged, record version 3 throughout.

The follow-up logs both raw estimates and their signed delta at each observation. Only this field is aligned on a clone for full protobuf comparison. All other fields including transition count, every durable column, all poll gates and the scheduled-only attempt audit remain mandatory. The observed +26 is not a required constant or a claim about other fixtures.

## Verified comparison

Actions 52128470080 job 161189468169 passed both columns at 50acaee7b418499b766a25a64705573f6e792af4. Three Go restarts plus Rust restart, Rust to Go and Go to Rust each closed before pickup with no observed stale delivery or committed start. Logs include estimates 993 to 1024 and 0 to 0 with unchanged SQL and version 3. This establishes neither estimate equality across owners nor a fixed delta.

M2: use the lost-ack base and M7 scheduled cancellation first. Take fixture changes from bdf71b39c, 3aa0df128 and 50acaee7b excluding intermediate notes, then take this final note. Skip merge e95ee7539. Preserve the partition selector when combining the workflow, cluster gate and pending-swap dispatch. ID reuse is not part of this result.

## Integrated verification

Actions `52199088870` passed on `a62aae207` with both partition and cancellation
selectors retained. Cancellation observations kept SQL at version 3 with no
committed start. Size estimates included 993 to 1024 and 0 to 0. This is
bounded delivery evidence and establishes neither size equality nor physical
queue cleanup. Full CI `52199088134` passed on the same revision.
