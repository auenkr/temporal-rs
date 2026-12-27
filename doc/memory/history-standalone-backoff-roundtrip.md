# Standalone timeout backoff round trip

`52183116162` covered workflow activities. `52182771451` included one
standalone swap; `52158633472` restarted once after non-eager pickup.
This separate caller starts a standalone activity eagerly, records a checkpoint
for either timeout kind and replaces History twice within the same 80s backoff.
StartToClose measures from start, not heartbeat. Each replacement must see
the original deadline, scheduled attempt 2, timeout and checkpoint. Compare
CHASM rows per hop and end to end before due. Retain stamp-two delivery,
checkpoint inheritance, terminal failure chain, stale completion rejection
and bounded duplicate poll. No workflow, failover or exact latency claim.
Actions verification pending. Remove the push trigger for integration.
