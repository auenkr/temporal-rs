# Live final heartbeat after Frontend loss

Start from `0f48c85dc`. Dispatch `worker-batch-failed-attempt.yml` with
`diagnose_loss=true` and `heartbeat_only=false`. Two samples per source run
both replacements. Each arm holds a page fetch, kills the only Frontend and
restarts it after the fetch fails at about ten seconds. The activity heartbeat
timeout is 60 seconds. This is distinct from the automatic Worker lease and
from the `outage` fixture where attempt one continues.

## Reproduced loss

[52886271464](https://github.com/auenkr/temporal-rs/actions/runs/52886271464)
on `a9d74fd561f849d4ac8e8c948de1da02c7ff35cf` failed one of eight arms.
In `batch-loss-rust-1/flush.log` the Rust source PID 4738 had buffered
progress and a failed activity. Its final heartbeat started at Unix ms
1798684770812. Independent health and membership passed 290 ms later. The
fixture's Describe succeeded at +3913 ms. Five sends returned Unavailable
at offsets 0, 467, 1113, 2638 and 6077 ms. The fifth jittered delay of
4557 ms exceeded the remaining 3923 ms. The retry loop waited to the deadline
without another send. The RPC ended with DeadlineExceeded at +10002 ms.
The failure report succeeded 8 ms later. No held heartbeat reached the new
Frontend. History scheduled attempt two with page one, two successes and no
errors. The original strict assertion stopped this arm before the Rust
replacement launched. The other seven arms retained six successes.

This isolates a final **RPC** timeout on the current implementation. The
activity did report its failure. The replacement did not discard a page.
The [earlier incident](worker-heartbeat-retry-cap.md) lacked a client trace,
so its exact cause remains unproven.

## Transport follow-up

[52888369595](https://github.com/auenkr/temporal-rs/actions/runs/52888369595)
on `ef9ab8239997e37538f6744288f658fe64da1a82` added observations of the
independent TCP dial loop. All eight arms passed. All four language pairs
resumed twice from page three, repeated two of eight prior operations with
unchanged IDs and finished attempt two with eleven successes and zero errors.
The fixture verifies each target's single cancellation request. Targets stay
open, so this does not resolve the separate [closing query gate](worker-batch-count-parity.md).

In sample one PID 2959 failed its last dial at Unix ms 1798685425962.
Four heartbeat calls returned Unavailable between that dial and the next
successful connection at 1798685431956. The fifth succeeded 1160 ms later.
Across the four Rust sources the successful final sends were numbers 5, 5,
5 and 2. A failed RPC can reuse the transport's last dial error. Independent
readiness cannot establish Worker connectivity. The failed sample above did
not include dial instrumentation, so the reconnect instant there is unknown.

## Decision

Keep the [diagnostic](../../evals/worker/testdata/batch_loss_trace.py) in the
Actions checkout only. It records the existing jitter draw and leaves the
10-second RPC budget, 400 ms initial retry and 4800 ms cap intact. The
fixture now marks a missing checkpoint as a failure before continuing in
trace mode to check the first saved bytes, real takeover and repeated IDs.
The missing-send continuation did not trigger in the second run. The normal
mode still stops immediately. No run can pass by accepting a stale page.

No runtime change is justified by these samples. The documented SDK policy
does not promise a final send at the deadline. A forced retry or connection
reset would change that behavior. Go controls show successful outcomes here,
not immunity to the same timing window. Timing instrumentation can perturb
results. Four `batch-loss-{go,rust}-{1,2}` artifacts per run retain traces for
seven days. Match PID, RPC type and ID within each subtest.
