# Matching task queue reporting

Base `150e81c0`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
`matching-describe.yml` overlays `evals/testdata/matching/describe_test.go`
into the eval driver on a disposable PostgreSQL runner. Start all four Go
services, collect Go responses, then replace only Matching. `SwapMatching`
checks the replacement executable and the fixture checks the three peer
PIDs. Distinct queue names prevent leftover tasks or cached responses from
the first owner contaminating the second sample.

Two write partitions but three read partitions distinguish list from stats
fan-out. List returns two keys per type and their owners. Send one task to
each workflow partition at priorities 1, 3 and 5. Direct Matching requests
exercise cold `OnlyIfLoaded`, missing versions, loaded status and priority
stats, explicit build IDs including a duplicate and a deployment, and
`AllActive`. Hold an activity poll open to compare reporting on and off.
The Go Frontend checks legacy status, aggregate stats and enhanced workflow
and activity results including pollers and reachability. Compare protobufs
after substituting the queue name, removing wall-clock poll access times,
and reducing positive backlog ages and add rates to presence. These are
not tests of exact timing or rate estimators.

Actions 51932072948 at dad2a1ae exposed two differences. An absent version
selection returned InvalidArgument on both but Rust omitted the instructions
for selecting the default queue. In deprecated enhanced mode, first request
only workflow for the unversioned build, then workflow plus activity within
the cache TTL. Go keeps the workflow cache hit before the activity miss and
merges the fresh fan-out into it. Three actual tasks therefore report as
three, six, six across the first call, expanded call and repeat. Rust used
to report three each time. This compatibility behavior is confined to
enhanced reporting, not durable backlog counts or default-mode statistics.
With multiple build IDs, the Go map iteration order is unspecified; this
fixture fixes one build ID and varies the ordered task types.

Actions 51934311398 passed after the fix at `492ffff2`. Matching suite
51934311206 at that commit passed Clippy, unit tests, Go reference cases
and PostgreSQL, MySQL and SQLite backlogs. Expanded swap 51936350767 at
`cb74acc5` and traced swap 51936952477 at `94880773` passed, including
gofmt and Rust formatting checks.

The latter uses the generated Go client overlay from `b9448575`. The
`matching-describe` artifact contains `trace/{go,rust}/calls.tsv` for
window `matching_describe`, caller `evals`. Both sides must return OK for
CountWorkers, DescribeTaskQueuePartition, DescribeVersionedTaskQueues,
DescribeWorker, ListTaskQueuePartitions and ListWorkers. Also require
NotFound for a missing worker, InvalidArgument for missing versions and
FailedPrecondition for a cold partition. Compare unique status sets, not
retry counts. This only traces direct eval calls, not calls inside peers.

Independently compare responses and error status protos. Heartbeat two
workers, filter by queue to one, compare count, list (both projections)
and full worker details. Compare both workflow and activity reports for a
deployment with no versioned tasks. This does not cover worker pagination,
multi-host ownership or a nonempty deployment backlog.
