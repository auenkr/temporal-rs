# PostgreSQL pgx scanner targets

At Go 6f1263af4e13f70502187053004d4680d582e043 the PostgreSQL plugin
registers both postgres12 and postgres12_pgx. Persistence.DefaultStoreType
checks whether the default store is SQL. The task queue scanner accepts SQL
and the executions scanner excludes SQL. The History scanner has its own
enable switch. Rust accepts both PostgreSQL plugin names in the SQL connector.
The normalized store name postgres12 cannot prove which plugin was selected.

The scanner comparison now supplies DB=postgres12_pgx to cluster processes
when SQL_PLUGIN=postgres12_pgx and checks each initial process environment.
The earlier harness defaulted the server to postgres12 independently of the
scanner clients. The primary and visibility schema bootstrap still uses the
standard PostgreSQL schema tool. Rust connects through its PostgreSQL
implementation. The pgx name selects the Go driver and compatible Rust config.

## Disposable Actions evidence

[Baseline 52638864972](https://github.com/auenkr/temporal-rs/actions/runs/52638864972)
at 0bf81d736 passed four jobs before changing runtime guards. Both enabled
target validators rejected pgx. Disabled Rust startup had no scanner owners.
Go and Rust task queue scans matched. Fresh and resumed History scans
matched with four successes, two expected errors, 101 age skips, two pages
and 105 retained records in each inventory table.

[Worker verification 52645440847](https://github.com/auenkr/temporal-rs/actions/runs/52645440847)
at 4214f4d40 passed all five jobs after sharing the endpoint check.

* [Guard tests](https://github.com/auenkr/temporal-rs/actions/runs/52645440847/job/162917407893)
  retained exact database and plugin allowlists, TCP on 127.0.0.1 with a
  nonzero port, no connection attributes and the independent opt-ins.
* [Disabled startup](https://github.com/auenkr/temporal-rs/actions/runs/52645440847/job/162917408446)
  again found zero scanner owners and no scanner cron.
* [History startup](https://github.com/auenkr/temporal-rs/actions/runs/52645440847/job/162917408413)
  registered the 12-hour cron and one workflow and activity owner. The
  immediate scan matched the baseline inventory and counts.
* [History shutdown](https://github.com/auenkr/temporal-rs/actions/runs/52645440847/job/162917408549)
  handed the cancelled activity to Go on attempt two with the same totals.
* [Task queue recovery](https://github.com/auenkr/temporal-rs/actions/runs/52645440847/job/162917408422)
  used replacement Rust Workers after shutdown and crash. Attempt two
  started after 10.45 seconds and 310.34 seconds respectively. The crash
  retained the five-minute heartbeat timeout.

Use pgx_only in scanner.yml to repeat the six distinct scenarios. The
manual selector was assembled after the two focused matrices. Default
coverage and stock activation are unchanged. The separate schedule
invariants, transient proxy and execution-reader guards were not expanded.
No shared SQL code changed.
