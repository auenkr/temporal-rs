# Cancel after replay, before pickup

Independent of the partition extension. Reuse the verified lost-ack base through two durable deliveries and scheduled takeover. Before any poll, submit one run-specific public cancellation. Pinned Go `handleCancellationRequested` immediately applies Canceled when no attempt is in progress. Expect an empty success response, terminal close without a start, matching reason, and `Activity canceled` failure with requester identity and encoded reason.

Probe both accepted RPC queue names (even when equal) directly and the public logical queue once each, three seconds per poll. Reject nonempty responses, unexpected errors, changed Describe or any additional committed LastAttempt snapshot. Empty or deadline proves no observed delivery in that call, not physical cleanup. Paired Actions verification pending.
