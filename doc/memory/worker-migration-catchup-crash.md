# Abrupt loss during ShardedWaitCatchup

Base f91dbf807. [Actions 52322675510, job 161821139701](https://github.com/auenkr/temporal-rs/actions/runs/52322675510/job/161821139701)
passed at c00355f667a95e82fb3d218a7beed13e7550711a against pinned Go
6f1263af4e13f70502187053004d4680d582e043. [Artifact 18059849807](https://github.com/auenkr/temporal-rs/actions/runs/52322675510/artifacts/18059849807)
retains executor.log and the go-stop-crash.pb and rust-stop-crash.pb histories.
Both crash cases and 76 prior checks passed. The evidence commit applies the
runner's formatting. No runtime fix was needed.

| Owner | Process killed | Replacement | Workflow run |
| --- | --- | --- | --- |
| Pinned Go activity | SDK poller PID 33076 | SDK poller in driver process | 01a2bd3b-8548-7732-879f-b9d3afdadc96 |
| Rust service | PID 33567 | Verified Rust executable PID 33657 | 01a2bd3c-1964-7057-9baf-9c5c86fb5e21 |

The Go activity runs in a separate test process so SIGKILL leaves its workflow
driver and loopback status server alive. After observing attempt one with the
expected identity, a heartbeat without details and two lagging polls, the
fixture kills and reaps the poller or Rust service. It admits the replacement
only after DescribeWorkflowExecution shows a single pending scheduled attempt
two with a heartbeat timeout. The read sequence must remain unchanged while
the Worker is absent. This distinguishes a crash from the graceful stop's
retryable Canceled failure.

On each side the trace was target, progress, progress, target, progress,
progress. The replacement reread the target at 95. Its first sample of 80
would have satisfied the old snapshot. The second reached 95. The linked
start event required attempt two, the replacement identity and a prior
heartbeat timeout. Each history showed one scheduled wait, one completion,
no cancellation and a completed workflow.

This tests same-language recovery on the isolated dedicated sharded queue.
The Go SDK driver uses a five-second heartbeat timeout and two attempts.
Progress is synthetic and local. No live replication, handover, cross-language
takeover or production activation was exercised.
