# Recovering a cancellation page save

The optional Rust journal now waits for each page to finish before preparing
the next. This trades inter-page overlap for a known completed prefix on a
save error. Within-page concurrency and the default unjournaled pipeline are
unchanged. The [operator fence](worker-planned-handoff.md) still has to exclude
other pollers, control admission and settle in-flight operations. The example
and Worker cannot enforce that fence. Keep the same journal and an enabled
Rust Worker throughout recovery. Stock Go ignores the extra checkpoint field.

On a transient selection insert failure, the Worker sends the normal progress
fields plus `PendingSelection` in the activity heartbeat. This carries the job,
run, namespace, selector, page number, both cursors and ordered workflow/run
pairs. The activity fails with retryable `BatchJournalUnavailable` before it
submits any target from that page. The Worker flushes held heartbeat details
on failure. Restrict access to History and the journal because these details
include the selected IDs and query. The Worker rejects a checkpoint whose JSON
data exceeds 1 MiB. A deployment can impose a lower heartbeat limit.

On resume the Worker checks the checkpoint identity and cursor against the
activity. A matching committed row must agree on members and outgoing cursor.
If the insert rolled back, the Worker inserts the recorded selection before
dispatch. A mismatched existing row cannot be overwritten. A missing resumed
page without the failed-save checkpoint still fails closed. Both paths use the
usual per-run intent and History ownership checks and continue at the saved
outgoing cursor. Only the interrupted page is captured. Future pages still
come from visibility. This does not guarantee recovery from an arbitrary
crash before the checkpoint reaches History, journal corruption or loss of
the entire database.

## Isolated eval

The `page` cases of `worker-transient-journal.yml` use the same pinned peers
as [target recovery](worker-transient-journal.md). One fenced Rust Worker
serves eleven selected runs and two excluded controls. An isolated PostgreSQL
relay interrupts the third selection insert. The before-commit case kills the
session inside a sleeping trigger. The lost-reply case withholds the insert
response through ReadyForQuery. An independent database connection checks
for two or three committed pages respectively and four confirmed intents.
The journal stays unavailable through the second activity attempt. The SDK
must observe both scheduled retries before the relay restores access.

The competing-client variants cancel the first run of the interrupted page
while the journal is offline. This changes the set visible to a fresh open
query. The original page must survive, the foreign winner must be denied,
and the Worker must create no intent and issue no cancellation for that run.
The checker compares each Worker dispatch ID, History source and count,
selection order and cursor chain, original checkpoint and page provenance.
The dispatch trace counts Worker operations. It cannot see transport retries.

## Verification

All seven live jobs in [run 53081058630](https://github.com/auenkr/temporal-rs/actions/runs/53081058630)
passed at `a805e61d2c592f55a209efd51c338ed48f7af885`. The first two pages
had four confirmed runs. Both retries reported 4 complete, 0 failed and 11
total. PostgreSQL refused a reconnect on attempt two. Attempt three restored
or replayed page two (zero-based), then saved pages three, four and five.
The two cursor copies in the heartbeat matched the durable selection.

| Cut | Committed pages at cut | Worker dispatches | Successes | Failures |
| --- | ---: | ---: | ---: | ---: |
| Before commit | 2 | 11 | 11 | 0 |
| Lost acknowledgement | 3 | 11 | 11 | 0 |
| Before commit with competitor | 2 | 10 | 10 | 1 |
| Lost acknowledgement with competitor | 3 | 10 | 10 | 1 |

All four cases had exactly eleven cancellation effects and two exclusions.
The original page row was marked replayed only in lost-acknowledgement cases.
Every credited run had one Worker dispatch. Neither competitor run had one.
The extended target confirmation regression and both stable planned handoff
sequences reached 11/11. The batcher filter passed 19 tests with one ignored.

The live run's quality job flagged an unnecessary reference in the cursor
comparison. After removing it, the [quality-only recheck](https://github.com/auenkr/temporal-rs/actions/runs/53082663588)
passed Worker formatting and locked all-target Clippy with warnings denied
at `f1632e174`. The retained workflow is manual-only.
