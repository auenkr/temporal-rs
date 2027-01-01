# History scanner interruption and checkpoint recovery

[Actions 53149739128](https://github.com/auenkr/temporal-rs/actions/runs/53149739128) passed on `10eb4ee40b221d1de9007e98e3134dddd3da505a`, based on `94c8509f13cdb20e9b1349963698f2398eb9d80b`. Go was pinned to `6f1263af4e13f70502187053004d4680d582e043`. [Artifact 18405214128](https://github.com/auenkr/temporal-rs/actions/runs/53149739128/artifacts/18405214128) includes the JSON heartbeat files, both receiver rounds, live logs and runner formatting patch. The temporary workflow was immediately restored at `6ad0f7000`.

## Why the ordinary suite skips this test

The Rust transient_handoff test consumes Go-generated files in RETENTION_DIR. The isolated runner builds the pinned history scanner suite with a Go test overlay, runs the sender, then explicitly runs the ignored Rust test and all Go receivers twice. Four other scanner tests passed, including a malformed progress regression. Both rounds assert exact sorted row IDs and final counters, including the stale case. No fixture requires real namespace data or an Admin write.

The synthetic inventory has two full pages of 100 rows and one final row. Row 0 returns a transient failure on the sender. Holding row 99 open leaves only 199 accounted rows while Go can already report page two. Closing it leaves 199 successes and one error. The third fetch is held so the cursor cannot be overwritten. Rust publishes only contiguous completed pages. Go trusts its saved token, including the incomplete page-two case. Rust rechecks the inventory when the number accounted for cannot justify that cursor.

## Live sequential activity owners

The eval starts pinned Go Frontend, History and Matching on disposable PostgreSQL and one workflow-only driver on a separate queue. The scanner activity queue is confined to one random evals-scanner-resume namespace. The Go SDK adapter runs the pinned Scavenger.Run and publishes the scanner's locked progress every 100 ms in test mode. Rust uses the scanner activity registry and Worker poller. Only inventory and inspection dependencies are synthetic. A live Describe must confirm attempt one, identity, counts and cursor before the harness interrupts the sender test process and waits for its exit. Each successor must finish on attempt two with a prior heartbeat timeout and a single linked completion.

| Source and state | Successor | Exact successor reads | Final successes / errors |
| --- | --- | --- | --- |
| Go open, PID 19372 | Rust 19406 | 0 through 200 | 201 / 0 |
| Go closed, PID 19535 | Rust 19542 | 200 | 200 / 1 |
| Rust closed, PID 19669 | Go 19672 | 200 | 200 / 1 |

These are abrupt test process interruptions. The workflow uses a ten-second heartbeat timeout. The run demonstrates idempotent read recovery and stable totals on repeated input. It does not establish exactly-once inspection across attempts or idempotence of destructive cleanup.

## Stale progress and scope

A page-two token with reset page and counters previously passed the Rust full-page check because zero finished rows equaled zero pages. The pinned Go file receiver inspected only row 200 and reported one success. Rust now discards that contradictory checkpoint and inspects all 201 rows. It also rejects negative counts even when their sum matches the expected page size. This conservative difference follows the existing incomplete-prefix policy. Valid checkpoints and short-page providers retain their behavior. A syntactically valid cursor whose counters agree but whose inventory changed cannot be detected by this check.

To reproduce, use the isolated worker-history-retention-live job environment and run bash evals/scripts/scanner-owner.sh from the checkout root. The tested commit contains the exact launch configuration. The ignored test remains fixture-gated. This exercise uses activity pollers and a driver workflow, leaving server startup, stock scanner registration, automatic scheduling, shared queues and production retention mutation outside the proof. No supervisor, scheduler or History service code changed.
