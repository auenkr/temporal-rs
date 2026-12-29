# Paired outage at a fixed initial heartbeat age

The opt-in `scheduler_align_heartbeat` comparison on `wip/dec29-6d9c48-phase`
uses the [original strict fixture](scheduler-long-outage-phase.md). Keep
its six misses and the earlier failures unchanged. The following results
are separate. No service code, policy or default activation changed.

At the original stop point, freeze the interval until callback due plus
five seconds. Read the first watcher heartbeat before stopping History.
Request shutdown at heartbeat age one second, reject skew above 100ms and
require the same event and heartbeat offline. Spend the frozen duration
from that request, so pre-stop alignment does not shorten the planned
outage. This shifts absolute wake time by the preparation interval. The
report verifies duration equality in nanoseconds. Each lane retains its
own callback budget. Neither physical exit nor launch time is forced.
Observe immediately after the first drain with the same 30s SQL deadline.

## Results

At `11c87be93a44f8aa8e7a72949a3da5812f90766e`, both
[History](https://github.com/auenkr/temporal-rs/actions/runs/52451934666)
and [Matching](https://github.com/auenkr/temporal-rs/actions/runs/52451934595)
**failed**. Four timing checks and the Matching fault and redelivery check
passed. Five of eight lanes passed the strict check. All eight completed
one callback and both targets in order. One iteration each, no reruns.

Each row gives Go control / candidate. Skew is absolute stop-request age
difference in milliseconds. Budget, physical downtime from stop return to
launch, wait age W, target start age T and SQL observation delay are seconds.
For misses the SQL delay includes diagnostic recovery.

| Pair | Skew ms | Budget | Downtime | W | T | SQL | Strict |
|---|---:|---|---|---|---|---|---|
| Go→Rust History | 0.418 | 28.596 / 27.251 | 28.681 / 27.339 | 37.873 / 37.840 | 67.018 / 66.908 | 29.165 / 29.132 | pass / pass |
| Rust→Go History | 0.095 | 28.945 / 26.990 | 28.987 / 25.080 | 36.990 / 38.243 | 67.016 / 67.019 | 30.058 / 28.812 | fail / pass |
| Rust→Rust History | 0.041 | 29.762 / 24.937 | 29.797 / 23.023 | 38.527 / 31.502 | 67.019 / 66.735 | 28.513 / 35.276 | pass / fail |
| Matching fault | 0.744 | 28.579 / 26.991 | 28.618 / 27.082 | 38.030 / 33.682 | 67.020 / 67.021 | 29.004 / 33.356 | pass / fail |

Stop requests were aligned. Rust-origin History stopped at heartbeat age
3.015s and 3.018s versus 1.063s and 1.068s for the corresponding Go
controls. Reconnect timing also varied. In the Matching pair Go READY was
8.277s after launch and Rust's on-demand TCP dial was at 5.443s. Their
watchers retried at ages 67.003s and 67.002s. Target ages differed by
0.805ms despite a 4.349s difference in W. At each of the eight observed
wait phases, the two recorded target starts project to the same side of
the deadline. These projections do not replace actual verdicts. The
comparison does not isolate transport performance or justify a policy change.

| Pair | Job | Artifact |
|---|---|---|
| Go→Rust | 162259913090 | 18116846659 |
| Rust→Go | 162259913168 | 18117311635 |
| Rust→Rust | 162259912839 | 18116058933 |
| Matching fault | 162259912745 | 18116627111 |

After `c9c32e5d8` use `22122a9fa` and this note. Skip the isolated callers
and their cleanup.
