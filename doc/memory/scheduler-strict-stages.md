# Where the 30 s scheduler lookup expired

[Focused Actions audit](https://github.com/auenkr/temporal-rs/actions/runs/52458889284)
at 61c6d0431, job 162282697979, checked eight retained lanes. It passed
the timing joins. **Four source lanes failed** the strict check. The audit
ran no service, changed no deadline and verified each original wake budget.
It uses History pairs only from 52451934666 and the shutdown pair from
52455668070. Artifact and revision pins are in
`evals/scripts/scheduler-deadline-audit.py`. Retention limits reruns.

All times below are milliseconds. Controls are Go → Go. Ready is the
replacement's initial shards ready log relative to launch, with millisecond
log resolution. Callback is the recovered blocker's durable delivery
completion relative to launch, an upper bound on dispatch. Neither is the
instant a client reconnects. Left is SQL deadline minus heartbeat expiry.

| Pair and lane | Ready | Callback | Left | First event after deadline |
|---|---:|---:|---:|---|
| Go → Rust control | 95.5 | 116.1 | 2872.5 | Passed |
| Go → Rust | 72.7 | 100.0 | 2839.8 | Passed |
| Rust → Go control | 92.0 | 136.2 | 1990.2 | Retry due |
| Rust → Go | 96.0 | 107.6 | 3242.9 | Passed |
| Rust → Rust control | 99.9 | 112.6 | 3527.5 | Passed |
| Rust → Rust | 76.4 | 95.0 | −3498.5 | Heartbeat expiry |
| Shutdown control | 96.9 | 104.6 | −2744.2 | Heartbeat expiry |
| Shutdown Rust → Go | 113.5 | 133.6 | 1998.9 | Target start |

The first constraint in two misses was the still-valid 65 s heartbeat.
Both deadlines preceded expiry by seconds. In all eight lanes event 19
attempt one regenerated at exactly the persisted deadline as requested,
but the assigned visibility was the shard cursor plus 1 ms. This put
visibility 708–881 ms past expiry on the two Rust replacements and
991–998 ms past expiry on the six Go replacements. Scheduled retry minus
the observed 1 s policy interval places retry calculation 1.2–2.5 ms
after that visibility. This bounds processing without claiming an exact
timer firing timestamp. Retry start followed scheduled time by 3.4–4.7 ms.

In the Rust → Go control, retry was due 6.8 ms after the deadline. In the
shutdown candidate, retry started 2.45 ms before the deadline, but target
two started 16.96 ms after it. Both had Go recovering History. SQL saw
the target 20–65 ms after its workflow start across the eight lanes,
including diagnostic polling after misses. No failed lane had a target
start inside the window. SQL polling alone cannot explain these failures.

There is no demonstrated Rust-specific delay to correct here. Keep the
heartbeat, retry policy, cursor protection, absolute outage anchors and
strict SQL gates. The shutdown fix remains independently supported.
