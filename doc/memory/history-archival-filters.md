# History-only archival and raw history V1

Base `984748389`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Port only the write and retention path from `aaf8f39fd`. Keep the base's
filestore, S3 and GCS readers. No Frontend implementation or configuration
changes. Only `file:` writes are supported. A required unavailable target
must stop retention; archive publication and the database transaction are
not atomic. Replaying the task may replace the same logical archive.

## Direct V1

Actions Evals `52034135017` on `a7f9638d6`, `scenario=history_handoff`,
`iterations=1`, `frontend=go history=rust matching=go worker=go`, passed.
The all-Go control and History-only candidate each bound the direct gRPC
trace to the History listener at `127.0.0.1:7234` and checked service PIDs.
Both returned four pages for five ordered events at page size one, matching
PostgreSQL `history_node` IDs and bytes exactly, including the terminal
page. Both rejected zero page size, all-zero bounds and a mismatched
continuation namespace with identical InvalidArgument messages. The
existing handoff subsequently closes the shard, checks range advancement,
and rereads the completed result and unchanged CHASM rows.

V1 includes both endpoints, unlike V2. Resolve omitted bounds before
validating the continuation, using its version-history snapshot rather
than a fresh workflow lookup. Select the end branch and move a divergent
start to the common ancestor. The live comparison uses local version zero
and production proto3 storage; it does not establish live divergent-branch
parity, alternate test serializers, malformed-wire errors or transfer of
a V1 cursor between implementations. The archive cursor tests are separate.

## Filestore restart

Actions `52034135663` on `a7f9638d6` passed Go→Go, Go→Rust, Rust→Go
and Rust→Rust. Only History changes. A PostgreSQL trigger rejects the
retention timer after publication; kill History while the live execution
still exists. The replacement must rewrite the archive and complete
retention. Rust→Rust instead blocks visibility publication, checks live
history remains readable without archival fallback, then repairs the path.
Go Frontend verifies the archived events, matching and nonmatching filters,
the final empty page and invalid status rejection.

Actions `52037062558` on `d55aa5633` passed pinned-Go/Rust filestore
history and visibility cross-reads, filtered pagination, SQLite writes,
disabled-provider and archive-task guards, V1 alternate branch/default
bounds, server check, gofmt and rustfmt. Changes since the paired run
were formatting, a unit test and workflow checks, and these notes.

## Cross-host V1 continuation and divergent branches

Follow-up `de49b08ab`, Actions `52038428661`, passed `history_handoff`
with the same History-only selector. This closes the earlier live fork and
cursor coverage gaps. After the ordinary baseline, an Actions-only fixture
adds a second branch to the disposable closed PostgreSQL execution. Nodes
1 and 3 belong to the shared ancestor; node 4 holds events 4–5 at version
10 on the fork and version 0 on the original branch. A server restart
forces a database reload. No production path creates the fixture.

- Starting at (4,10) with default end must rewind to (3,0) on the current
  branch. Selecting end (5,10) must return the alternate branch.
- Each source serves the first page, then its replacement consumes the
  unchanged token to exhaustion. The client checks version histories,
  effective start, complete node order and exact stored batch bytes. The
  Go→Go control and Go→Rust and Rust→Go trials passed on port 7234.
- `history-baseline/<impl>/cursors.jsonl` is distinct from the fixed-PID
  trace because these requests intentionally cross process replacements.
  This tests selection and paging, not replication-driven fork creation.
