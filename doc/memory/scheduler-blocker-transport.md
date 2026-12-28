# Blocker history reads during long scheduler outages

Actions `52183503035` at `351ee71c015a620b5ed5bb4639d90b059695bb5c` **failed**. One comparison ran three paired jobs with pinned Go Frontend and Worker `6f1263af4`. All six lanes drained in order. Two missed the unchanged 30-second target-two check. This follows `scheduler-first-target-timing.md` with new measurements, without changing the application retry policy, probes, waits, or service implementations.

## Reconstructing the timeline

In each job, use `blocker-attempt` timestamps for the marked SDK iterator through `blocker-return`. Match the terminal run ID to `blocker-rpc` in the artifact's `baseline-logs` or `rust_history-logs` under `03-frontend-go.log`. Restrict to the iterator window to exclude earlier reads. Match the connection pointer in that process to `blocker-channel` for 127.0.0.1:7234. Use the first observed READY after replacement, collapsing duplicate observations of the same connection. The Go overlay passively observes the actual channel with GetState and WaitForStateChange. It never calls Connect or resets backoff. A state timestamp includes observer scheduling and brief transitions may be missed.

Times below are seconds. READY is relative to the first SDK attempt. Gaps sum each attempt end to the next start. The last gap column measures only the portion of the final inter-attempt gap after READY. Gaps overlap reconnection, so adding them to READY would double-count time. The last two columns use the original watcher files, fields five minus three and field six.

| Artifact suffix | History | Run prefix | SDK Unavailable count | Read | READY | Gaps | Last gap after READY | Wait to target two | Strict |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| go-to-rust | Go → Go | 0bf912ee | 2 | 1.869 | 1.838 | 1.021 | 0 | 32.306 | fail |
| go-to-rust | Go → Rust | a58b402d | 4 | 7.422 | 3.998 | 5.920 | 3.421 | 28.369 | pass |
| rust-to-go | Go → Go | d5399ffc | 3 | 3.925 | 2.485 | 2.793 | 1.437 | 28.932 | pass |
| rust-to-go | Rust → Go | 77493ca5 | 2 | 1.882 | 1.527 | 1.154 | 0.352 | 29.695 | pass |
| rust-to-rust | Go → Go | d3e7ab0c | 4 | 8.014 | 5.168 | 6.538 | 2.842 | 26.790 | pass |
| rust-to-rust | Rust → Rust | 8c68e9d9 | 0 | 0.002 | −4.515 | 0 | 0 | 35.480 | fail |

## What delayed completion

Five reads encountered a channel still recovering after the fixture's cluster readiness checks. The 15 unsuccessful SDK attempts lasted about 0.35–0.38s apiece. Inside those calls Frontend invoked History repeatedly. The overlay saw TRANSIENT_FAILURE at the start of 61 failed inner calls, including one within a successful outer call. `status.Code` at the inner wrapper printed Unknown for those errors. Unavailable is the SDK observation. Each successful inner read began in READY.

In Go → Rust the fourth SDK attempt ended at 23:12:21.807 UTC. The channel reached READY at 23:12:21.915. The next SDK attempt started at 23:12:25.336 and returned OK in 2.9ms. The final 3.421s after readiness was spent between attempts. In the paired Go control the last SDK attempt was already running when READY arrived at 23:09:56.461. An inner call failed at 56.439, then succeeded at 56.491. No further SDK attempt was needed. Rust → Rust had a ready channel well before the first read and still missed the strict check.

The gaps are consistent with client retry backoff and include scheduling overhead. They do not measure individual timer sleeps or explain why each channel reconnected when it did. The result separates cached channel recovery from the residual wait for another SDK attempt. Both can postpone first-target completion and consume part of the independent watcher heartbeat interval before the strict clock starts. A faster read can therefore expose a deadline miss. One sample per candidate cannot establish a language-specific defect. Keep both failures and the immediate first completion after verification. No service change or timing adjustment follows from this run.
