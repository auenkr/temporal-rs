# Two-process SQL scanner ownership

The manual scanner-registration comparison keeps the disabled, ring and
per-host single-process controls. TestScannerHosts uses two Worker binaries
on one disposable Actions runner with pinned Go Frontend, History and
Matching. It checks both /proc executables and the Worker membership
addresses on ports 7239 and 7249. The Rust cases use fresh evals- namespaces,
both opt-ins and the separate History inventory. Neither scanner queue may
have a Rust poller in temporal-system.

## Observations

[Run 52574853008](https://github.com/auenkr/temporal-rs/actions/runs/52574853008/job/162676213971)
at 8419d51ee failed in the Go arm. Artifact 18169405639 retains both
passing Rust cases and the Go timeout. The three single-process controls
passed first.

* Per-host Rust processes 40734 and 40927 advertised distinct addresses
  on both workflow and activity queues for both scanners. PID 40734 handled
  both first runs. After its clean shutdown PID 40927 handled both new runs.
* Ring placement used namespace ID 77819df4-b611-4977-af38-6198156ea927.
  The pinned 100-replica FarmHash lookup predicted PID 41130 on port 7249.
  Both processes joined before namespace registration. Only the predicted
  owner polled and processed both scans. After its SIGTERM and successful
  exit, PID 40991 on port 7239 processed both fresh runs.
* Both Rust arms retained both original cron run IDs. Each probe checked
  workflow completion identities, one activity start on attempt one, one
  activity completion and no workflow task failure or timeout. Matching can
  cache pollers, so survivor membership and fresh histories establish the
  handoff independently of when the old row disappears.

The first Go task queue scan missed the one-minute completion deadline.
The Worker log recorded scavenger startup at 17:41:48.303 UTC and processing
of live-cross at 17:41:48.330 and .334. In pinned Go 6f1263af4,
service/worker/scanner/taskqueue/scavenger.go checks outstanding work on a
one-minute timer. The activity in scanner/workflow.go checks liveness every
ten seconds. That makes the timeout plausible without proving the exact
cause. The follow-up logs any one-minute miss and allows a separate 35s
observation of that same Go task queue run. It never resubmits the scan.

[Go-only run 52578121139](https://github.com/auenkr/temporal-rs/actions/runs/52578121139/job/162687610307)
at 97b289844 passed ownership on a fresh disposable PostgreSQL database
(artifact 18169446703). Both task queue probes missed 60 seconds. The
original runs 01a2c2eb-a606-7dbd-acf3-97321c69a1b1 and
01a2c2ec-bb20-7b79-892a-50d53265eaa8 completed during follow-up. Go PID
20133 on port 7239 handled both initial scans. Both addresses appeared on
all four poller lists while PID 21029 was also live. After PID 20133 exited,
only port 7249 remained in membership and on all four lists. The survivor
processed both probes on the first activity attempt. Both cron IDs persisted.

Go uses per-host scanner placement in temporal-system. Ring placement is
an additional scoped Rust control. These split runs establish ownership
across graceful shutdown on one machine. They do not establish a 60s Go
completion bound, simultaneous execution by both Workers, recovery of an
in-flight activity, or stock Rust startup. No runtime change was needed.
