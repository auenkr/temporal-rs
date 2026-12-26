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

## History task assessment (not implemented)

`services/history/background.rs` already registers Category::ARCHIVAL and
dispatches ArchiveExecution. `engine/delete.rs::archive_execution` rejects
enabled targets before creating the retention timer. Keep that guard until
the executor can distinguish history from visibility: `is_archival_enabled`
combines both. Do not authorize deletion for an unsupported target.

Follow `go/service/history/archival_queue_task_executor.go`: snapshot the
current branch token, next event ID, close version/time, namespace URI and
workflow key while holding the closed-run lease; release before persistence
and file I/O. After every required target succeeds, reacquire and recheck the
closed state and version before adding the retention task. Test stale versions,
reopened runs, partial writes, unsupported targets and retries before enabling.
No changes to History task execution, replication or deletion in this slice.
