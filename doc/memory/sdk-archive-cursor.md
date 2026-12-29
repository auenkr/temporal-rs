# Archived visibility cursor across Frontend replacement

[Job 162495502039](https://github.com/auenkr/temporal-rs/actions/runs/52522585903/job/162495502039)
passed at `cb6421f0fb6b1b005e3858ddcc781ad5dcbe3f04`.
[Artifact 18145357065](https://github.com/auenkr/temporal-rs/actions/runs/52522585903/artifacts/18145357065)
is temporal-sdk-archive-cursor with seven-day retention and SHA-256
`cbebe388d395d59e3ef5436ec46154bd6ecca4b93619febfb40c7a3712cfcd91`.
On [the two-reader fixture](sdk-archive-frontend-swap.md) through
`8e10ab9a0`, pick `1a7c0a629` and `64966cdee` together plus this note.
Skip the temporary triggers and their removals. Manual transfer_cursor
enables replacement automatically.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 passes the public
ListArchivedWorkflowExecutions token to the filestore provider. Its
visibility_archiver.go sorts by descending close time then hashed run ID
and supplies a continuation on a full page, including the last full page.
The SDK passed the original bytes without decoding or translating them.

The two sequential ArchiveEcho workflows completed before primary
retention. After deletion, the original Frontend listed completed
ArchiveEcho records one at a time. The first page was archive-control,
the second archive-target, and the third empty with no token. The SDK
saved the first response token in page-one.token and finished this
reference traversal. SQL confirmed zero matching execution, current
and visibility rows before the launcher replaced only Frontend.

Both Go → Rust and Rust → Go passed with each of Go and Rust History
(gggg, rggg, grgg, rrgg). On a new connection the replacement's first
archived list request used the saved bytes, namespace, query and size.
It returned the same second record and an empty terminal page on the
next request. Both readers rejected a malformed token with InvalidArgument.
Each arm passed both history and visibility checks and 14 mutations,
including changed saved bytes, missing resume input, duplicate result,
unexpected terminal token and changed query. The check compares the
resumed record and follows each reader's own next token. It does not
require identical encodings of independently issued tokens.

[Initial job 162489182470](https://github.com/auenkr/temporal-rs/actions/runs/52520715775/job/162489182470)
failed before replacement. Added calls exhausted namespace visibility
quota during filter checks. The passing fixture spaces archive list calls
by 500 ms without changing quotas or acceptance criteria. Scope is a
static two-record runner-local filestore with Go Matching and Worker.
Concurrent writes, tied close times and external storage remain untested.
