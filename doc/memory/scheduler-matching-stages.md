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

## Why the Go windows opened later

The SQL clock starts immediately after target one drains, at entry to
the second lookup in scheduler_to_workflow_drain.go. It ends 30 s later.
Expiry is fixed at the last persisted event 19 heartbeat plus 65 s.
Thus a window opening before heartbeat age 35 s cannot reach expiry.
Even age 35 s leaves no time for regeneration, policy or dispatch.
The observed second targets all started near age 67.02 s.

The following ages in seconds use the offline heartbeat as zero. Exit
is the return of StopService. Launch starts the replacement. Original
stop requests were not instrumented, so exit is not a request proxy.

| Pair | Matching | Last heartbeat UTC Dec 29 | Exit | Callback due | Launch | SQL start | SQL deadline |
|---|---|---|---:|---:|---:|---:|---:|
| Original | Go | 04:22:42.754738 | 0.142 | 23.729 | 28.839 | 38.310 | 68.310 |
| Original | Rust | 04:27:36.999096 | 0.181 | 20.192 | 25.295 | 30.869 | 60.869 |
| Aligned | Go | 05:07:10.579353 | 1.068 | 23.688 | 29.685 | 38.030 | 68.030 |
| Aligned | Rust | 05:12:18.222992 | 1.017 | 22.104 | 28.098 | 33.682 | 63.682 |

Heartbeats followed watcher starts by 6.4/6.2 ms original and 4.1/5.7 ms
aligned (Go/Rust). Aligned pre-stop and offline heartbeats were identical
within each lane. Stop requests at ages 1.000881/1.000137 s preserved
their own 28.579/26.991 s budgets. Aligning requests did not equalize
outage duration. Original wake was due plus 5 s. Both pairs used the
same Go callback code. Its 25 s exponential retry samples 80–100% of
the interval (go/common/backoff/retrypolicy.go). The relative due ages
are consistent with jitter, but include the offset between callback
failure and watcher heartbeat. The random draws were not recorded.

* Original Rust opened 7.441 s younger. Launch was 3.544 s younger,
  largely because the callback was due 3.537 s younger. Launch to blocker
  read took 5.324/5.326 s. The read took 3.877/0.003 s. Go Frontend
  logged TRANSIENT_FAILURE attempts and reached READY 8.525 s after
  launch versus 1.997 s in the Rust Matching lane. Read return to SQL
  start took 0.270/0.245 s. Frontend was Go in both lanes.
* Aligned Rust opened 4.349 s younger. Launch was 1.587 s younger.
  Both reads began about 5.33 s after launch and took 3 ms. Read return
  to SQL start took 3.013/0.249 s. Go Matching's held-run event 2
  RecordWorkflowTaskStarted calls failed on connection 0x36cab55ab808
  until READY at 05:07:48.541 UTC. History first rejected the injected
  request 2.952 s after read return versus 0.109 s for Rust. Rust's
  observed TCP dial at launch plus 5.443 s is not a READY measurement.
  Redelivery after rejection was actually slower on Rust by 80 ms.

Sources are jobs 162237962053 and 162259912745, the watcher timing and
phase files, watcher-phases.json, Matching transport logs and owner 08
target-fault records in the artifacts above. These are two observations
of independent reconnects. They do not establish a systematic advantage.
Slower pre-lookup work consumed more of the same heartbeat in both Go
controls. Delaying first completion or moving the deadline would distort
the comparison. No additional instrumentation or rerun was needed.
