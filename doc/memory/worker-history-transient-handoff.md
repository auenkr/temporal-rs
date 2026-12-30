# Scanner handoffs after a transient History error

The manual worker-history-retention.yml comparison exchanges JSON heartbeat
details between the pinned Go scavenger and Rust registered activity. Each
source attempts rows 0 through 199. History returns Unavailable for row 0.
Row 99 blocks while all 100 rows on page two finish. The third fetch stalls
before it can replace the cursor. The fixture captures progress with row 99
open and again with it finished. Healthy receivers see the same inventory
plus the final row 200. Each test checks exact inspection IDs and rejects
unexpected deletion.

## Incomplete prefix

Go exposed page two with 198 successes, one error and token Ag==. Only
199 of the 200 advertised rows had finished. Rust exposed page zero with
no counts or token. Both mixed handoffs and Rust to Rust visited rows
0 through 200 exactly once on the receiving attempt. This repeats 198
successful reads, retries the transient failure, finishes the blocked row
and reaches the tail. The receiver reported 201 successes and zero errors.
Go to Go trusted the premature token, read only row 200 and left row 99
unfinished. Its final totals were 199 successes and one error.

## Completed prefix

After row 99 finished, both senders reported 199 successes, one error and
the page-two token. All four receivers inspected only row 200 and finished
with 200 successes, one error and no cursor. Unavailable counts as a finished
inspection for that pass. A later fresh scan can revisit it. Treating it as
an orphan or subtracting its count from a complete checkpoint would change
the pinned behavior. No runtime or activation change was needed.

## Evidence

[Initial run 52624392506](https://github.com/auenkr/temporal-rs/actions/runs/52624392506)
stopped on Go formatting. [Comparison 52625357243](https://github.com/auenkr/temporal-rs/actions/runs/52625357243/job/162849962200)
at ca72d669b passed the eight combinations and 38 filtered Rust tests,
then failed on one Rust line wrap. The paired Rust case runs explicitly
after the filtered suite. [Formatting 52627346253](https://github.com/auenkr/temporal-rs/actions/runs/52627346253)
passed on the corrected files at f8141eeaa.

The Go sender snapshots its locked in-memory progress. The Rust sender
reads the activity heartbeat channel. This tests serialized checkpoint
semantics with mocked persistence and History. It does not establish which
heartbeat a server would persist at a particular crash time, nor does it
measure duplicate external writes. See worker-history-prefetch.md for the
separate live SQL crash controls.
