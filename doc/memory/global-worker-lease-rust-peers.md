# Grouped Worker leases with Rust Frontend and Matching

[Actions 52449401810](https://github.com/auenkr/temporal-rs/actions/runs/52449401810)
passed all four new cases at `a7a980ddf8cef212ec7fd4914d522f8104d1703a`
on `48359e2fe`. Go was pinned to `6f1263af4e13f70502187053004d4680d582e043`.
The [Go peer controls](combined-worker-lease-dec29.md) were reused without
rerunning them. Each job checked the service arguments and executable paths
and recorded Rust Frontend and Matching processes. All 42 workflow library
tests passed in each job.

| Worker | History | Artifact | CHASM run at expiry |
|---|---|---|---|
| Go | Go | 18116266453 | 01a2c01fc78e789abc4fd90f97393e6a |
| Go | Rust | 18114618701 | a732b54dabf44b73b62eb304abf26a6a |
| Rust | Go | 18114104550 | 01a2c01e16cc748b9b8c0a7e44d1c055 |
| Rust | Rust | 18115122565 | 192e1dac5fd543fe8d3c72590eb98f65 |

Default, DLQ and parent-close pollers retained three distinct keys under
one group. List and Describe agreed. Automatic renewal advanced the 90-second
deadline by 55–65 seconds without changing the run. Each final ShuttingDown
snapshot fell inside the stop interval and retained identity, PID, key,
group, queue and start time. Worker shutdown left the deadline unchanged.
The same run became inactive with zero logical timers within 30 seconds
of the deadline. The three remaining service PIDs stayed fixed.

Manual dispatch keeps Go peers by default. Select `peers=rust` for these
cases. When integrating onto the dispatch-only workflow at `8b7fd3cdf`,
omit the isolated push trigger. No runtime changes are needed. The two
peers varied together in separate disposable clusters. Split peer pairs,
live replacement and crash recovery remain outside this comparison.
