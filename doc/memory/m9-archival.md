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
