# Reserving one final heartbeat send

[Focused Actions 52890068551](https://github.com/auenkr/temporal-rs/actions/runs/52890068551/job/163739663121)
passed at `3807c964788b938e7f2d9d3fbcfd119ceba3a43d` above `ae77c060f`.
Dispatch `worker-heartbeat-boundary.yml` without inputs after registration.
The temporary branch trigger was removed and the runner's rustfmt diff applied.
The workflow only edits the disposable checkout, runs tests and uploads
`heartbeat-boundary`. No production source or strict gate changes.

## Design

The [overlay](../../evals/worker/testdata/heartbeat_boundary.py) replays the
[observed loss](worker-heartbeat-live-loss.md) for a 60-second activity
heartbeat timeout, 48-second throttle, 4800 ms cap and 10000 ms RPC deadline.
Both policies use the actual Rust retry loop with fixed send gaps including
scheduling overhead. Sends occur at 0, 467, 1113, 2638 and 6077 ms on the
paused clock. The next sampled delay of 4557 ms exceeds the remaining 3923 ms.
The existing policy waits for expiry. The candidate allows one extra send
only on Unavailable when backoff would reach the deadline and at least 1200 ms
remain. It wakes 1000 ms before the original deadline and checks time again.
These thresholds are experimental choices. Ordinary RPCs keep their policy.

## Results

The [paused-clock fixture](../../rust/evals/heartbeat_boundary.rs) starts
with two successes saved and attempts to store six. Cells show saved successes
and final-heartbeat sends. The previous successful heartbeat is excluded.

| Service condition | Existing saved / sends | Reserved saved / sends |
| --- | --- | --- |
| Healthy | 6 / 1 | 6 / 1 |
| Available at 6000 ms | 6 / 5 | 6 / 5 |
| Available at 6078 ms | 2 / 5 | 6 / 6 |
| Available at 9000 ms | 2 / 5 | 6 / 6 |
| Available at 9001 ms | 2 / 5 | 2 / 6 |
| Unavailable throughout | 2 / 5 | 2 / 6 |
| Available at 7000 ms with a 2 s response delay | 2 / 5 | 2 / 6 |
| Terminal NotFound | 2 / 1 | 2 / 1 |

The candidate retained the new checkpoint in four cases versus two, with
37 sends versus 32. These deliberately selected cases are not an outage
frequency estimate. Both policies returned terminal errors immediately and
all deadline failures ended at 10000 ms. Four existing RPC tests passed under
each policy.

A separate loopback gRPC Worker test accepted checkpoint 1, buffered
checkpoint 2 and failed the activity. After five refusals, the existing
policy ended with checkpoint 1 and the candidate stored checkpoint 2 on
send six before reporting failure. With continuous refusals both retained
checkpoint 1. The candidate added one send in each arm, a 20% increase in
final-heartbeat attempts. This measures RPC sends, not new TCP dials.

The experiment does not establish real reconnect timing, durable History
writes, Worker takeover, Go SDK parity or load under correlated outages.
A fixed reserve can synchronize clients. A delayed reply can also leave
server-side persistence uncertain. Keep this isolated from production.
