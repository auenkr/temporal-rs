# Concurrent History scanner inspections

At Go 6f1263af4e13f70502187053004d4680d582e043 the History scavenger
in service/worker/scanner/history/scavenger.go uses ten task workers and
one rate-limited loader. Rust previously awaited each branch in sequence.
A slow DescribeMutableState, Admin request or branch deletion blocked all
later inspections in that activity.

Rust now polls up to ten inspection futures per activity. A single rate
limiter still charges every row before filtering. The waiting permit stays
alive while other inspections complete. The minimum age is sampled per
row. Ready results update the counts in completion order. Cancellation
drops the outstanding futures with the activity. It cannot undo an RPC
already committed by a peer.

Rust drains a page before publishing its next cursor. Go can prefetch
across pages and publish the cursor on fetch. Rust retains the completed
page boundary to avoid skipping unprocessed branches on retry. A slow
last row can therefore still delay the next page. This change leaves
scanner activation, inventory isolation and Admin scope unchanged.

## Actions at 895bcf2b4

[Comparison 52615477597](https://github.com/auenkr/temporal-rs/actions/runs/52615477597/job/162816286585)
passed the pinned Go scavenger and Rust registered activity controls. Ten
mock History calls blocked on an eleven-row page. Releasing one admitted
the last row. Draining produced eleven successes on one page. Rust also
cancelled with ten calls pending, checked the saved zero-page checkpoint
and verified that the activity released the inventory. The live age test
and retention proposal comparison passed. The filtered Rust scanner and
global suite reported 37 passed and three ignored.

[PostgreSQL 52615477478](https://github.com/auenkr/temporal-rs/actions/runs/52615477478/job/162816286208)
passed both server guard tests and the two-namespace injected Worker with
Rust History and Frontend. Cron successors 98d2e340-1743-4eff-8b95-2a22deed6a5a
and 6b2ba935-2287-42eb-8326-f837929d8381 each recorded three successes,
one scope error and one young branch skip. One exact Admin call deleted
the selected run. The repeat cleaned its old branch. The independent
expired run and both live successors survived. The concurrency limit
was tested with blocked mocks. The live fixture checks safety and does
not measure sustained SQL throughput.
