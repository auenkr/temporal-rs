# Optional scheduler SQL observations at equal heartbeat ages

Pick ec4c8e23e on the existing long-outage reporter (c9c32e5d8 or
equivalent). Keep the original strict SQL deadline. In a reusable
evals.yml caller already configured for a paired scheduler long outage,
set `scheduler_equal_age_sql: true` alongside `scheduler_long_outage: true`.
The default is off. Matching still uses `scheduler_matching_pair: true`.
Heartbeat alignment is independent. No service or timing changes.

The step runs after watcher-ages.py even when a lane failed. It reads
watcher-phases.json and both raw watcher and timing files from RESULTS,
checks the expected pair and cross-checks timestamps and verdicts. Missing
or inconsistent evidence fails the report. The summary shows each
original monotonic strict result separately from projections. The normal
results artifact includes scheduler-equal-age-sql.json in nanoseconds.

Each projection subtracts a common wait age from both recorded SQL
observation ages relative to each lane's persisted heartbeat. The
deadline age is exactly that wait age plus 30 s. Observations after
misses include diagnostic recovery. No projection changes a verdict,
issues SQL or estimates the first instant a row was visible.

[Actions 52459975104](https://github.com/auenkr/temporal-rs/actions/runs/52459975104)
job 162286252368 at f7d465124 passed. The isolated caller ran only
evals/scripts/check-scheduler-equal-age.py using read-only Actions access.
It verified the source revision and run, rebuilt the watcher summary,
and checked both anchors against pinned SQL ages. History 18116058933
and Matching 18116627111 each retained a Go pass and a candidate miss.
Each rejected a missing lane, missing observation, flipped verdict,
missing timing file and truncated timing file. The check depends on
artifact retention. No service comparison was repeated. Omit the
branch-only caller f7d465124. Future live workflow invocation was not
exercised by this artifact-only check.
