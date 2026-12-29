# Scheduler long outage at matched heartbeat ages

Base `b3834b9249ad59cf534f377427ba26c92755c3d0` contains `829fde410`.
Keep the same outage (callback due plus five seconds), original wait start
after target one, 65-second WatchWorkflow heartbeat and 30-second SQL limit.
In `eventually`, a successful read bypassed the elapsed-time check. A last
sleep or in-flight read could therefore produce a false pass. Bound only the
strict second lookup with its absolute deadline and reject late success by
monotonic elapsed time too. Retain the miss across diagnostic recovery.

In [52202223439](scheduler-target-start-fault.md) the second target started
at heartbeat age 67.036s with Go Matching and 67.022s with Rust. At Go's
35.118s wait phase both start times imply more than 30s remaining. At
Rust's 39.426s phase both imply less. The actual Go miss stands.
[52194821976](scheduler-matching-peer.md) had four misses in six lanes,
three without failed first-target records. Frontend and Matching reconnect
independently. A slow first delivery can move the wait later and make the
second lookup appear faster. These observations do not justify changing
runtime backoff, adding retries or delaying the first drain.

Read watcher-phases.json per pair. Times are nanoseconds. READY and dial
offsets are relative to replacement launch and are distinct observations.
Held-run record calls use event two. At each observed wait age, subtract
that age from both history start ages. These are descriptive projections,
not observations of a new run or substitutes for strict SQL verdicts.

## December 29 verification

Both [History](https://github.com/auenkr/temporal-rs/actions/runs/52445287196)
and [Matching](https://github.com/auenkr/temporal-rs/actions/runs/52445287158)
**failed** at `0c158957ff2c2900e240b3b4265b2cbf87b479d9`. One iteration
per lane, no reruns. Pick `c9c32e5d8` for the fixture and reporter. Omit
the two isolated push callers. All eight lanes completed one callback and
two ordered targets. Six missed the original strict lookup. Diagnostic
recovery and successful redelivery checks leave those failures intact.

Seconds rounded to milliseconds. W, R and T are heartbeat ages at strict
wait start, watcher attempt two and second target start. SQL is elapsed
from W until the successful read, including diagnostic recovery for misses.
FE and M are first observed channel READY offsets from launch, except
Rust Matching (*) which records its on-demand TCP dial. The comparison
uses the held run's scheduled event 2 and the terminal blocker's reads.

| Pair | Lane | FE | M | W | R | T | SQL | Strict |
|---|---|---:|---:|---:|---:|---:|---:|---|
| Go→Rust History | Go control | 2.327 | 9.036 | 35.083 | 67.002 | 67.019 | 31.955 | fail |
| Go→Rust History | candidate | 8.747 | 7.351 | 35.603 | 66.820 | 66.840 | 31.313 | fail |
| Rust→Go History | Go control | 7.520 | 9.892 | 35.538 | 67.002 | 67.018 | 31.516 | fail |
| Rust→Go History | candidate | 5.440 | 6.806 | 35.974 | 66.999 | 67.016 | 31.052 | fail |
| Rust→Rust History | Go control | 9.197 | 6.926 | 36.109 | 67.000 | 67.181 | 31.126 | fail |
| Rust→Rust History | candidate | 0.154 | 9.992 | 37.029 | 66.932 | 66.955 | 29.958 | pass |
| Matching fault | Go | 8.525 | 8.942 | 38.310 | 67.001 | 67.018 | 28.764 | pass |
| Matching fault | Rust | 1.997 | 5.439* | 30.869 | 67.000 | 67.017 | 36.183 | fail |

Five misses began before heartbeat age 36s. Even 65s expiry plus the
mandatory 1s retry exceeded their deadlines. For the sixth, the Rust→Rust
pair's Go control had only 109ms beyond that nominal retry age. Its
watcher started at 67.000s and target two followed 181ms later. At the
control's W both recorded target starts imply misses (31.072s and 30.846s).
At the candidate's W the projections are 30.151s and 29.926s.

The Matching verdict reversed relative to 52202223439. The pinned Go
blocker read took 3.877s versus 0.003s and the two launches differed by
3.544s in heartbeat age. At Go's W both target starts imply 28.71s,
at Rust's W both imply 36.15s. Rust's T was 0.723ms earlier in heartbeat
age. This sample does not support a runtime reconnect or retry change.

| Pair | Job | Artifact |
|---|---|---|
| Go→Rust | 162237962385 | 18115275810 |
| Rust→Go | 162237962709 | 18115530901 |
| Rust→Rust | 162237962933 | 18114882533 |
| Matching fault | 162237962053 | 18113757701 |
