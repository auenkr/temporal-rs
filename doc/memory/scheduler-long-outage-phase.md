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
