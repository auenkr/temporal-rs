# Main push queue and compatibility cost, 31 December 2026

**First investigate sharing the Persistence store server build across
the three database jobs.** Matching has a similar opportunity. Keep
each database suite and every live Worker comparison. The Worker timer
step dominates elapsed time, but the available records do not establish
that another workflow tested the same behavior.

## Queue delay and execution

The sample is the three most recent complete main push groups before
c538e28b6. The Actions runs API was filtered by branch main and event
push, then the jobs API was read with per_page=100 for each run. All
29 runs succeeded on attempt one. The 80 jobs below exclude skipped
jobs. Wait is job started_at minus created_at. Execution is completed_at
minus started_at, including setup and cleanup. Job creation can follow
an upstream dependency, so measuring every wait from the push would
overcount queue time. Workflow run_started_at equaled created_at even
when individual jobs waited. The sums span parallel jobs and are neither
billed minutes nor elapsed time. The last column measures push group
elapsed time from run creation to the final workflow update.

| Main SHA and slowest run | Runs | Jobs | Wait sum | Execution sum | Longest wait | Elapsed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [935e19a26](https://github.com/auenkr/temporal-rs/actions/runs/52906276960) | 10 | 27 | 326 s | 7,492 s | 150 s | 27m49s |
| [438329e3b](https://github.com/auenkr/temporal-rs/actions/runs/52920175856) | 10 | 27 | 85 s | 7,378 s | 36 s | 29m27s |
| [b94b88295](https://github.com/auenkr/temporal-rs/actions/runs/52931595077) | 9 | 26 | 350 s | 7,358 s | 139 s | 29m49s |

70 of 80 jobs started within two seconds. Seven waited at least 30 s.
The median was 2 s and nearest-rank p95 was 50 s. Excluding CI, 68
jobs accumulated 427 s waiting and 18,618 s executing. Worker
compatibility finished last each time. Its sdk job waited 2 s on each
push and executed for 1,657, 1,758 and 1,775 s. Deployment drainage
and schedule reservation timers consumed 908, 926 and 928 s of those
jobs, about 53% combined. The SDK worker build took 277, 338 and 360 s.

Queue pressure can still affect the critical path. On the newer
[c538e28b6 Worker run](https://github.com/auenkr/temporal-rs/actions/runs/52938731145)
both downstream jobs were created at 09:21:24 UTC. Compare started at
09:23:26 and sdk at 09:24:46, waits of 122 and 202 s. That push was
still running at sampling and is excluded from the totals.

## Priorities and limits

1. **Persistence, then Matching.** Each workflow repeated a named Rust
   build on SQLite, PostgreSQL and MySQL. The following estimates retain
   the slowest build in each triplet and subtract it from the sum. They
   measure candidate runner time before producer setup, transfer, queue
   and cache costs. Parallel execution means a shared build could even
   increase wall time.

| Main SHA | Persistence build seconds, SQLite / PostgreSQL / MySQL | Candidate | Matching build seconds, same order | Candidate |
| --- | --- | ---: | --- | ---: |
| 935e19a26 | [87 / 95 / 99](https://github.com/auenkr/temporal-rs/actions/runs/52906276884) | 182 s | [65 / 67 / 66](https://github.com/auenkr/temporal-rs/actions/runs/52906276813) | 131 s |
| 438329e3b | [118 / 75 / 114](https://github.com/auenkr/temporal-rs/actions/runs/52920175911) | 189 s | [69 / 90 / 58](https://github.com/auenkr/temporal-rs/actions/runs/52920175897) | 127 s |
| b94b88295 | [82 / 96 / 101](https://github.com/auenkr/temporal-rs/actions/runs/52931595251) | 178 s | [69 / 75 / 75](https://github.com/auenkr/temporal-rs/actions/runs/52931594968) | 144 s |

   This gives 183 s per push for Persistence and 134 s for Matching on
   average. Step names alone cannot prove binary identity. First compare
   target, features, toolchain, profile, native dependencies and any
   database-specific build inputs. Share only identical outputs within
   the same trusted run and attempt. Verify provenance and digest, retain
   cache publication and build locally on the runner if reuse fails.
   Measure net runner time and end-to-end time before expanding.

2. **Check overlap in Matching's test job.** Package Clippy and test
   steps took 171, 151 and 158 s combined per push. The preceding full
   CI dispatches also passed Clippy and Test. A workspace invocation
   can resolve different features from a package subset. Compare flags,
   features, test inventory and cache duties before allowing any skip.
   Preserve package checks whenever proof is incomplete.

3. **Treat Worker elapsed time separately.** Investigate a verified
   SDK binary cache or isolating timer comparisons from other live
   cases only after checking shared cluster state, clock assumptions,
   setup costs and available runners. Do not shorten timers or assume
   the standard matrix substitutes for the live comparisons.

Exact-SHA run listings showed only CI dispatched off main on these
three revisions ([first](https://github.com/auenkr/temporal-rs/actions/runs/52903529485),
[second](https://github.com/auenkr/temporal-rs/actions/runs/52916810369),
[third](https://github.com/auenkr/temporal-rs/actions/runs/52928115329)).
There was no matching independent compatibility dispatch to reuse.
Keep [CI reuse](ci-main-dispatch-reuse.md) scoped to its verified jobs.
This audit used existing run, job and step metadata only. No workflow
was dispatched or changed.
