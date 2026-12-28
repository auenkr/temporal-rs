# Why the 30-second drain deadline can expire before watcher recovery

Overlap check found the persisted-event diagnosis `786da25a9` and equal-age comparison `5aa8ab527`. This audit reuses Actions `52176171030` at `612bb2c67` and the earlier Go failure in `52173604025`. No new dispatch or service change. Preserve both runs as strict failures. The narrower outage in `52170656405` is a different control.

## Three independent clocks

* Pinned Go `6f1263af4` schedules V1 WatchWorkflow with a 65-second activity heartbeat timeout, 1-second initial retry and 30-second maximum retry interval in `go/service/worker/scheduler/workflow.go` lines 1815–1835. All lanes use the Go Worker. The maximum retry interval does not set the fixture's deadline.
* `go/service/worker/scheduler/activities.go` lines 118–150 and 216–241 record a heartbeat before each long poll and bound the poll context to 60 seconds, five seconds short of the heartbeat timeout. The worker can lose its History host much sooner. In artifact `18002763014` the candidate Worker logged target PollMutableState host loss at 22:07:11.359 UTC and activity 19 attempt-one heartbeat RPC deadline at 22:07:21.359 UTC. Artifact `18003766112` also logs target host loss at 22:01:33.487 UTC. A worker-side failure alone does not prove that History received it. The persisted retry cause in all six lanes was heartbeat timeout. Event 8 watches the blocker. Event 19 watches the first target.
* `evals/internal/scenarios/scheduler_to_workflow_drain.go` lines 444–472 start the strict clock immediately before looking up target two after draining target one. The activity clock runs from the last **persisted** heartbeat. Completing target one or recovering the callback does not reset that clock. The second observation window retains the original failure.

## Budget measured from the actual strict wait start

Subtract the third field of each `temporal_*-watcher.txt` from the fourth and fifth fields for the retry and target delays. The final column is the recorded assertion, independent of timestamp arithmetic. Values are seconds, rounded to milliseconds. Target start is the history event time, not the database polling time.

| Artifact | History | Wait to retry | Wait to target two | Strict result |
| --- | --- | ---: | ---: | --- |
| 18002763014 | Go → Go | 23.939 | 23.962 | pass |
| 18002763014 | Go → Rust | 30.438 | 30.476 | fail |
| 18003766112 | Go → Go | 27.013 | 27.032 | pass |
| 18003766112 | Rust → Go | 36.060 | 36.078 | fail |
| 18002004779 | Go → Go | 27.908 | 27.935 | pass |
| 18002004779 | Rust → Rust | 28.744 | 28.775 | pass |

The Go → Rust deadline fell at heartbeat age 66.527s, after the timeout but 438ms before attempt two. Rust → Go expired at age 60.941s, over four seconds before even reaching the 65s timeout. Neither miss could be explained by dispatch after retry. The target followed attempt two by 38ms and 18ms respectively. Both reached the target slightly earlier in heartbeat age than their paired controls. The earlier Go → Go miss in job `161334214029` also waited about 33.1s. The traces establish a shared watcher timeout path. They do not isolate why the first target completed at different heartbeat ages or account for every millisecond between timeout eligibility and retry start.

All six eventually completed two ordered targets and retained the callback and result checks. Keep the 30s gate unchanged and report eventual recovery separately. Do not delay first completion to align clocks, shorten the outage, or treat eventual success as a pass. No latency equivalence or Rust-specific production fix follows from these samples.

The [first-target timing audit](scheduler-first-target-timing.md) attributes most of the difference in wait start times to blocker history reads before first-target completion. The logs cannot separate client retry delays from channel reconnection time.
