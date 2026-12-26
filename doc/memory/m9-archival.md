# M9 history archival: filestore retrieval

`temporal_common::archival::read_history_page` is a blocking reader for an already
resolved directory. Go concatenates three decimal FarmHash fingerprints without
separators, then appends `_<signed close failover version>.history`. Choose the
numeric maximum only on an initial unversioned read. A continuation token wins
over a supplied version. Count events toward the page size but never split a
batch. Go reports Internal when discovery finds no version in an existing
directory, versus NotFound for a missing directory or explicit missing version.
Rust rejects out-of-range batch offsets instead of panicking on a slice.

Actions run 51901506122 passed on 3835471d with Go submodule 6f1263af.
`history-archival.yml` overlays `evals/archival/testdata/history_test.go` into
the pinned filestore package. Go encodes disposable versions 9 and 10 and reads
the first page. Rust reads both files, compares token bytes and resumes Go's
token despite a conflicting version. Go resumes Rust's token. Both formatting
checks passed. No permanent archive or external provider credentials needed.

## Typed round trips

`write_history` accepts complete `History` batches, checks the final event's
version and successor ID, then persists a same-directory temporary file by
rename. The reader now returns typed batches. Both directions use the pinned
descriptor set with prost-reflect; discard unknown JSON fields as Go does.
The eval uses separate Go and Rust directories and compares every batch via
Go `proto.Equal`, including marker oneofs, timestamps, maps and binary payloads.
Run 51902068297 on 23337458 passed both Go invocations and the Rust test,
including rejection of an incorrect next event ID without replacing the file.
The subsequent rustfmt assertion layout check failed; 3a6268ae applies its diff.
Run 51903512766 on 3a6268ae passed both cross-reads and both formatting checks.

## Persistence and provider registration

`temporal_persistence::archival::HistoryProvider::register` enables filestore
only for an enabled history target with filestore config. Frontend registers
this validator through `ArchivalUris`; disabled and unsupported providers still
return Unimplemented. Only absolute local `file:///` URIs without query or
fragment are accepted. Unix file and directory creation modes respect umask.

`archive` follows `ExecutionManager::read_history_branch_by_batch` tokens to
exhaustion, not just until a short page. It checks IDs from 1, version bounds,
and the terminal event against the expected close version and next ID before
publishing. File encoding and atomic replacement run on a blocking worker.

Actions 51905705316 passed at 193ae025. In-memory SQLite held three nodes
from the pinned Go fixture. With a one-node page limit, the first two partial
branches were rejected without creating the destination; the complete branch
round-tripped through both Rust and pinned Go, including two retrieval pages.
Disabled-provider tests, Go/Rust formatting and `cargo check --locked -p
temporal-server` passed. M5 confirmed no overlap with OpenAPI work.

The provider buffers the full history, propagates missing-branch errors,
and does not implement legacy
JSON enum aliases, cloud stores or a Go-style byte-targeted blob iterator.

## Frontend read routing

The production WorkflowHandler uses cluster history read settings and the
registered provider. Only explicit run IDs with `skip_archival=false` and
mutable-state NotFound select the namespace's history URI. A namespace may
have disabled new writes while retaining its historical URI. Empty URIs return
Go's InvalidArgument. A missing run ID or any other probe result uses live
History. Disabled reads skip the probe to preserve Rust defaults; pinned Go
still probes when reads are disabled but ignores the result. Archived pages
flatten complete batches, return the provider token, and propagate the start
event's Nexus serialization context only on the first page.

Actions 51908270639 passed at a6102bb8. `evals/archival/testdata/frontend_test.go`
overlays the pinned Go WorkflowHandlerSuite, using the real filestore with
mock History and namespace services. Rust compares decoded response protobufs
for first and continuation pages, skip, disabled reads, live state, unavailable
probe and current run without an ID. The first page includes Nexus context.
The same run passed SQLite cross-reads, server check and Go/Rust formatting.
This is handler-level coverage, not a running multi-service cluster.

## History filestore task execution

`services/history/background.rs` registers Category::ARCHIVAL and dispatches
ArchiveExecution. History startup now passes the registered provider into
WorkflowApi. There is no new default target. `engine/delete/archival.rs`
separates the two namespace targets: a successful history file does not
authorize retention if visibility is also required. Visibility is unsupported
and fails explicitly. A failed history write returns Unavailable for retry.

Following `go/service/history/archival_queue_task_executor.go`, snapshot the
branch, next ID, close version, DB record version and targets under the lease.
Release before reading history and writing the file. The writer syncs the
temporary file, renames it and syncs its directory on Unix. Reacquire, clear
the cached run and reload persistence. Only a matching completed run proceeds
to timer creation, using its reloaded close time. Hold the lease through task
insertion. Retries can replace the same versioned file. A changed run can leave
a file behind, but that attempt cannot queue deletion. This is not a distributed
transaction between SQL and the filesystem. No replication changes.

Actions 51910878455 passed at 7c48e5bd. A real shard with the in-memory test
store closed a workflow and executed its generated archive task. A blocked
destination, changed DB record during history read, and unsupported second
target each left zero retention timers. The unchanged history-only retry
queued one timer. No mutable state was deleted. A second fixture exercised
the same archive plan against SQLite with the pinned Go batches, repeated
writes and changed snapshot fields; both Frontend handlers read this task's
output and compared all seven responses. Server check and formatting passed.
These fixtures do not cover queue restart; see the separate cluster eval below.

## Crash and mixed History takeover

Actions 51914477818 passed all three cases at 08f23023. The handler/SQLite
cross-read workflow 51914477826 also passed. `archival-restart.yml` builds
unmodified pinned Go and Rust server binaries. Each case has its own PostgreSQL
service, four separate Temporal services and a private shared directory. The Go
overlay is for the eval driver only. No production fault flags or defaults change.

The driver registers a fresh namespace with a 12-second retention period,
starts and terminates one run, and captures its live history. A PostgreSQL
trigger rejects timer inserts containing this run ID. A sequence increments
outside transaction rollback, so the driver can observe the rejected insert
after publication, verify the file with Go's JSONPB codec and kill History.
The execution must still exist. After resetting the file mtime and releasing
the gate, the replacement replays the task against the same database. In both
Go-to-Rust and Rust-to-Go runs the same file was rewritten, with no duplicate
file and no changed events. After live history returned NotFound, first Go and
then Rust Frontend paged through all three events with `archived=true`.

With visibility required, Rust-to-Rust restart kept the run live and the
history file readable, and never attempted a retention insert through the
20-second post-restart window. This is a bounded negative check, not proof of
permanent retention. Both services must see the same file URI. This does not
simulate storage loss, cross-host mount behavior or a crash mid-rename.

Full CI 51912833057 passed at 705e5251, including the service swap and
isolated Worker matrices. Only the dedicated restart workflow, fixtures and
these notes changed afterward. No server discrepancy required a code fix.

## Opt-in filestore visibility follow-up (after d85f114f)

This supersedes the unsupported visibility target above. Namespace defaults
remain disabled. History and visibility use independent cluster filestore
configuration and modes. A visibility record is JSONPB at
`<root>/<namespace ID>/<close Unix nanos>_<decimal FarmHash64(run ID)>.visibility`.
Stage outside the namespace directory: Go parses **every** name in it, so a
temporary file there can poison a concurrent query. Sync the file, rename it,
then sync the destination and staging directories. Both paths must be on the
same filesystem. Use trusted archive roots shared by the servers.

Capture the closed execution, target URIs, memo, stringified search attributes
and history identity under the workflow lease. When attributes were relocated,
follow Go's fetcher: read the namespace-aware visibility manager unless the
namespace dynamic setting disables fetching. Do not re-map aliases from that
public result. Release the lease for file I/O. A history success followed by
visibility failure must remain retryable. Reacquire, evict and reload, then
compare the full plan, including record version and visibility contents,
before inserting a retention timer. The two files are not an atomic pair;
retry replaces the same paths. No SQL visibility schema or defaults changed.

Unfiltered `ListArchivedWorkflowExecutions` orders by descending close time,
then descending **lexicographic** decimal run hash. A full page always gets
a cursor, even when the next response is empty. Nonempty filters return
Unimplemented rather than silently yielding an unfiltered result. No cloud
providers, archive indexing, or filtered query language here.

Actions 51921282283 at 080d71d2 passed all three disposable PostgreSQL
restarts. Go→Rust and Rust→Go rewrote the same run's history and visibility
files after a rejected retention insert; Go compared the entire decoded
visibility protobuf including memo. Rust→Rust used a regular file in place
of the visibility directory. Across a crash and 20 seconds of retries, live
history stayed readable and no retention insert was attempted. Removing the
obstruction allowed publication and eventual deletion. Both Frontends then
returned equal archived visibility pages and accepted Go's last-page cursor.
The fixture does not force relocation or test concurrent alias configuration
changes, host power loss, or mount failures.

At c4bdb050 the full restart matrix passed again (51923145384) and
51923145443 passed the pinned Go/Rust filestore comparison, disabled
provider checks, SQLite, shard retention guards, Frontend history checks,
server check and formatting. The visibility fixture exchanges cursors for
two runs with identical close timestamps and checks binary memo, Unicode
keyword, nanoseconds and idempotent replacement. The shard test bumps the
persisted record version during history I/O: even when both writes succeed,
the stale plan schedules no retention until a fresh retry succeeds.

## Filestore query filters (after 6f1efc5d)

The Go filter grammar now replaces the unfiltered-only limit above. Use
case-sensitive WorkflowId, RunId, WorkflowType and ExecutionStatus equality,
CloseTime numeric Unix nanoseconds or quoted RFC3339 bounds, parentheses
and AND. Conflicting equalities short circuit before token decoding. Bounds
are inclusive internally; strict operators adjust by one nanosecond. Count
only matches toward a page and resume using the last match's time and run ID.
Defaults, provider selection and retention guards were not changed.

Actions 51927429645 at f55d17b8 passed pinned Go/Rust comparisons over ten
records including timestamp ties, mixed statuses, interleaved nonmatches,
token handoff both ways, typed record equality and invalid filters. Bad
RFC3339 input checks InvalidArgument, not identical Go parser text. Actions
51925604460 passed all three filtered restart cases at 79ddde6b (before
formatting only). Full CI 51927428924 passed its check job; service evals
were still running when work paused for Matching.
