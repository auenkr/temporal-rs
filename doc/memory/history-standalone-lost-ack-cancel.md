# Cancel after replay, before pickup

Independent of the partition extension. Reuse the verified lost-ack base through two durable deliveries and scheduled takeover. Before any poll, submit one run-specific public cancellation. Pinned Go `handleCancellationRequested` immediately applies Canceled when no attempt is in progress. Expect an empty success response, terminal close without a start, matching reason, and `Activity canceled` failure with requester identity and encoded reason.

Probe both accepted RPC queue names (even when equal) directly and the public logical queue once each, three seconds per poll. Reject nonempty responses, unexpected errors, changed Describe or any additional committed LastAttempt snapshot. Empty or deadline proves no observed delivery in that call, not physical cleanup. Paired Actions verification pending.

Baseline 52125871328 at bdf71b39c predates M7 scheduled cancellation. The follow-up merges M7 8ecf3545c with its Rust tree unchanged (production fix 072527c07). M7 run 52123306721 covered retry cancellation, not this pre-pickup replay case. Do not pick the comparison merge as a second production fix.

Baseline job 161181156740 failed the first Go restart on full Describe equality after polling, still CANCELED. This does not establish Rust divergence. Diagnostics retain strict equality, compare each poll against the initial terminal response and every execution and CHASM column, and collect the attempt audit before returning drift. No projection is exempted.
