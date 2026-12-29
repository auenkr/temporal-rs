# Scheduled retention through the injected Worker

Select cron=true in worker-history-retention-live.yml. This implies server,
poller and persisted age. Choose History and Frontend independently. The
fixture starts one disposable @every 15s workflow on the registered scanner
queue. It leaves the Worker's own 0 */12 * * * schedule unchanged and checks
that its run ID stays fixed with only a start event. Avoid crossing midnight
or noon UTC during this test because an overlapping stock scan fails isolation.

Keep the inventory inserts uncommitted until the first run closes with an
empty page. Commit only after rechecking both namespaces. Subsequent scans
use the exact new execution run ID from the preceding completion. The SDK
close iterator waits for one run with the original 40-second timeout. Read
unfiltered history for the actual completion and require the cron initiator,
original and previous run IDs, positive backoff and a first workflow task
start at or after the recorded due time. Terminate the fourth pending run
by exact ID. This exercises two real cron successors without waiting 12 hours.

[Actions 52613185360](https://github.com/auenkr/temporal-rs/actions/runs/52613185360)
passed at 619463c43 on disposable PostgreSQL with pinned Go Matching and
cluster Worker. Both startup guard tests passed in each arm.

* [Go History and Frontend](https://github.com/auenkr/temporal-rs/actions/runs/52613185360/job/162808428667)
  ran deletion 913d19a6-5d5f-4775-8ce5-1d2cba1a7e24 and cleanup
  c1631cdd-45b9-4345-8621-20705077f569 on injected Worker PID 20328.
* [Rust History and Frontend](https://github.com/auenkr/temporal-rs/actions/runs/52613185360/job/162808429587)
  ran deletion 9e34e2c4-f5b6-4b71-9549-9b7b2c6c9567 and cleanup
  3739cff3-9249-4f5e-8488-c91691e5e884 on injected Worker PID 20170.

Each successor reported three successes, one scope error and one age skip.
Exactly one Admin call deleted the selected expired execution per job.
Its old inventory tree and node survived until the repeat scan. The other
expired namespace retained its database state, visibility and inventory.
Both live successors, the recent closed control and young branch survived.
The fixture uses seeded ages and a separate cron ID. It does not establish
elapsed retention expiry or execution at the production schedule boundary.
