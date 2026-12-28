# First-target timing during the long scheduler outage

Reused failed Actions run `52176171030` at `612bb2c67`. No workload rerun. This extends `scheduler-long-outage-budget.md` with the cause of the unequal watcher ages at the start of the strict wait. The Go Worker and Frontend remain pinned to `6f1263af4` in every lane.

## What holds the first target open

The first target was already running before History stopped. In `evals/internal/scenarios/scheduler_to_workflow_drain.go` the fixture deliberately leaves it open until History recovers and the blocker callback and result have been verified. The launch is tied to the jittered persisted callback due time plus five seconds. It is independent of the target watcher's heartbeat. The replacement committed callback attempt two 118–188 ms after launch in these six lanes. The fixture only observed success after cluster readiness, 5.32–5.35 seconds after launch.

Between `reverse callback status=Succeeded` and `scheduler callback recovered` the fixture reads the terminal blocker's close event via GetWorkflowHistory and performs local checks. The latter log prints a stored delivery timestamp. Use its Actions line timestamp to measure when verification ended. In each artifact, match `03-frontend-go.log` entries for GetWorkflowExecutionHistory to the terminal blocker run ID, excluding the target and unrelated RPCs. The five lanes with a prolonged read logged Unavailable with connection refused on 127.0.0.1:7234 during this interval. These are Frontend observations and do not establish that the new process was down throughout that interval.

| Artifact | History | Heartbeat to launch (s) | Launch to observed callback (s) | Blocker read and checks (s) | Logged failed reads | Checks to first drain (s) | Strict start age (s) | 30s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 18002763014 | Go → Go | 29.970 | 5.347 | 7.560 | 4 | 0.184 | 43.060 | pass |
| 18002763014 | Go → Rust | 29.140 | 5.346 | 1.860 | 2 | 0.183 | 36.527 | fail |
| 18003766112 | Go → Go | 27.025 | 5.322 | 7.519 | 4 | 0.124 | 39.989 | pass |
| 18003766112 | Rust → Go | 25.481 | 5.328 | 0.003 | 0 | 0.130 | 30.941 | fail |
| 18002004779 | Go → Go | 26.190 | 5.343 | 7.393 | 4 | 0.165 | 39.091 | pass |
| 18002004779 | Rust → Rust | 28.578 | 5.344 | 4.160 | 3 | 0.177 | 38.258 | pass |

These are approximate stage boundaries using Actions log timestamps, the embedded `launch` and the persisted heartbeat. The last age and strict flag come directly from each lane's watcher artifact. The first drain log follows successful task completion and result retrieval. The interval from the `target=1 started` log line to `reverse drained ordinal=1` was only 11–27 ms. The embedded target start time predates the outage. No exact server-side close timestamp for target one is implied.

## Why the faster check can fail

Go → Rust began waiting 6.533s earlier in heartbeat age than its Go control. The blocker verification was 5.700s shorter and launch was 0.830s earlier. Rust → Go began 9.048s earlier, with 7.516s less blocker verification and a 1.544s earlier launch. In Rust → Rust the 3.233s shorter verification was largely offset by a 2.388s later launch. Thus the largest paired differences arose in reading the blocker before issuing the first completion. They did not require slow first-target writes or slow callback delivery. The traces cannot partition client retry backoff from channel reconnection or explain each transport failure.

An earlier first completion leaves more time until watcher 19 reaches its independent heartbeat timeout and retries. The mixed waits were 30.476s and 36.078s to target two. **Both remain strict failures.** All six eventually drained in order with the original result checks. Earlier run `52173604025` also had a Go-only miss. Keep the 30s assertion and immediate completion after verification. No delay, deadline extension, additional application retry or production change is justified by this sample.
