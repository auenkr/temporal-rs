# Matching outage deadlines

[Artifact audit 52459247876](https://github.com/auenkr/temporal-rs/actions/runs/52459247876)
at 9071e5868, job 162283873693, passed four timing joins. Both original
Rust Matching **strict failures stand**. Only Matching varied. Go History
replaced Go History and the Go scheduler worker used a 65 s heartbeat
and 1 s initial retry. No additional service runs or timing changes.

* Original 52445287158, artifact 18113757701, revision 0c158957f.
* Aligned 52451934595, artifact 18116627111, revision 11c87be93.

Times in ms. Wait age starts at the persisted heartbeat. Left is the
strict deadline minus expiry. Key lag is regenerated visibility minus
expiry. Residual is durable retry start minus that visibility minus the
1 s retry interval. Target lag runs from retry start to target two start.
SQL lag runs from target start to observation, including diagnostic
recovery for misses.

| Pair | Matching | Wait age | Left | Key lag | Residual | Target lag | SQL lag | Total lookup |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Original | Go | 38310 | 3310 | 995.262 | 5.900 | 16.552 | 56.018 | 28763.519 |
| Original | Rust | 30869 | −4131 | 994.904 | 5.402 | 16.684 | 34.430 | 36182.515 |
| Aligned | Go | 38030 | 3030 | 997.647 | 5.430 | 16.938 | 14.167 | 29003.978 |
| Aligned | Rust | 33682 | −1318 | 996.008 | 6.079 | 18.734 | 16.374 | 33355.672 |

Event 19's first regenerated key requested heartbeat plus 65 s and
received cursor plus 1 ms in every lane. The same run's attempt-two
heartbeat request independently matches its durable retry start plus
65 s. For Go, the original and aligned residuals respectively comprise
1.235–2.062 ms to inferred retry calculation, 2.633/2.845 ms from retry
due to Matching receipt, 0.097/0.126 ms to pickup and 1.109/1.224 ms to
record start. Both were synchronous matches. Rust lacks separate watcher
receipt and pickup logs. Its residual includes all these steps and cannot
be attributed solely to dispatch.

The first target's rejected request and distinct successful request
preceded the lookup in all four lanes. Rejection to success took
146.981/128.110 ms (Go/Rust original) and 53.572/133.116 ms (aligned).
That redelivery is separate from watcher dispatch. Both Rust windows
closed before the heartbeat expired, even assuming zero subsequent work.
Neither dispatch nor SQL latency explains those misses. No service fix
is demonstrated. Keep the strict gates and original anchors.

Use 759d896c0 for the standalone audit while artifacts remain available.
Skip the branch caller 9071e5868.
