# Matching at identical persisted heartbeat ages

The equal-age approach in `5aa8ab527` and the existing
`evals/scripts/watcher-ages.py` already compare retry and target history.
This diagnostic adds paired SQL observations. It reuses the [four retained
lanes](scheduler-matching-stages.md) checked by 52459247876. Original
job 162237962053 used artifact 18113757701. Aligned job 162259912745
used 18116627111. No new clocks, sleeps, service runs or grace periods.

## Original strict results

Each lookup started immediately after its own first drain. The limit
remained exactly 30 s. Both Go controls passed and both Rust Matching
lanes failed. A later successful diagnostic read does not change a miss.

| Pair | Go strict lookup | Rust strict lookup | Rust recovery observation from lookup start |
|---|---:|---:|---:|
| Original | 28.763519 s pass | 30.000404 s timeout | 36.182515 s |
| Aligned | 29.003978 s pass | 30.000976 s timeout | 33.355672 s |

## Paired diagnostic only

Subtract each lane's last persisted event 19 heartbeat from its timestamps
in `watcher-phases.json`. Use each actual wait age W in turn for **both**
lanes. Compare with the same age W + 30 s. The last two columns are
recorded ages minus W, in seconds, ordered Go / Rust. SQL uses the first
successful observation retained by the fixture, including recovery.

| Pair and source of W | W | W + 30 | Target two start | SQL observation |
|---|---:|---:|---:|---:|
| Original Go | 38.310213 | 68.310213 | 28.707501 / 28.706778 | 28.763519 / 28.741208 |
| Original Rust | 30.868906 | 60.868906 | 36.148808 / 36.148085 | 36.204826 / 36.182515 |
| Aligned Go | 38.030205 | 68.030205 | 28.989810 / 28.990615 | 29.003978 / 29.006989 |
| Aligned Rust | 33.681522 | 63.681522 | 33.338494 / 33.339299 | 33.352661 / 33.355672 |

At either Rust deadline both watchers were still before their 65 s
heartbeat expiry. At either Go deadline both second targets had started
and both SQL observations were already recorded. The historical target
start ages differed by −0.723 ms original and +0.805 ms aligned (Rust
minus Go). The SQL observations differed by −22.311 ms and +3.011 ms.
At age 67.060 s in the original pair both targets had started, but only
Rust had recorded the SQL observation. At age 67.035 s in the aligned
pair only Go had recorded it. These gaps measure sampling as well as
service work. They do not establish when a row first became visible.

Replaying ages does not replay SQL calls. In particular, the earlier
anchor can precede the other lane's first drain. The comparisons above
describe recorded milestones at a shared age and never substitute a
different start time for an actual gate.
