# Cancel after replay, before pickup

Independent of the partition extension. Reuse the verified lost-ack base through two durable deliveries and scheduled takeover. Before any poll, submit one run-specific public cancellation. Pinned Go `handleCancellationRequested` immediately applies Canceled when no attempt is in progress. Expect an empty success response, terminal close without a start, matching reason, and `Activity canceled` failure with requester identity and encoded reason.

Probe both accepted RPC queue names (even when equal) directly and the public logical queue once each, three seconds per poll. Reject nonempty responses, unexpected errors, changed Describe or any additional committed LastAttempt snapshot. Empty or deadline proves no observed delivery in that call, not physical cleanup. Paired Actions verification pending.

Baseline 52125871328 at bdf71b39c predates M7 scheduled cancellation. The follow-up merges M7 8ecf3545c with its Rust tree unchanged (production fix 072527c07). M7 run 52123306721 covered retry cancellation, not this pre-pickup replay case. Do not pick the comparison merge as a second production fix.

Baseline job 161181156740 and M7 comparison 52126138778 failed the first Go restart on full Describe equality after polling, still CANCELED. This does not establish Rust divergence. Strict diagnostic run 52126806475, job 161184144867 at 3aa0df128, found only `info.state_size_bytes` changed from 991 to 1017 (+26) after each of the original, replay and public polls. Outcome and all execution and CHASM columns were unchanged, record version 3 throughout.

The follow-up logs both raw estimates and their signed delta at each observation. Only this field is aligned on a clone for full protobuf comparison. All other fields including transition count, every durable column, all poll gates and the scheduled-only attempt audit remain mandatory. The observed +26 is not a required constant or a claim about other fixtures.
