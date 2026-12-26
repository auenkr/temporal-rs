# Frontend filestore and visibility controls

From `e4a77e11c`, port only the read side of `aaf8f39fd`. No History writer,
retention processor, or other service changes. Go `6f1263af4e13f70502187053004d4680d582e043`
owns archive publication and live deletion in both runs. The standard Docker
template enables the two filestore providers but defaults namespaces to off.
Use `EVALS_SCENARIO=frontend_archive` with `evals run` in `evals/`; the selector
loads `config/frontend-archive.yaml` to shorten retention and archival polling.
The Evals dispatch selects `frontend=rust`, `history=go`, `matching=go`,
`worker=go`, one iteration. The production matrix needs an explicit single-swap
case: manual inputs otherwise run *after* the automatic matrix. Run 51994067070
passed both intended sides, then Rust History did not delete the live run.

Actions 51995589111 passed at `fd98dff8e36d20082fc00a0a660b0e8cd2eebad8`
on PostgreSQL with isolated databases and verified processes. CI 51992494459
passed its check job including formatting, Clippy, build and tests on the same
Rust code; the subsequent unfocused matrix was cancelled. Separate trace
51994074499 at `0f975ae4fe82e2ec6891f589a7bc531c79fcf26b` used the same scenario
and server with M5 overlay `599b071fb` on 127.0.0.1:7233. Its report-only
inventory paired 11 WorkflowService methods, 10 with OK, and passed the
missing-method and wrong-window controls. Do not merge the trace branch.

Both public clients received Unknown with masked hash `c94c63a1` for each
non-directory destination, then registered the same namespace with valid
paths. UpdateNamespace rejected replacement of either URI with InvalidArgument;
DescribeNamespace confirmed neither changed. Unknown is not an inventory credit.
Live list and count use a nested workflow ID/type/run ID predicate. After
termination, compare every archived event against live history only once
Describe returns NotFound and live visibility count reaches zero. Both traces
show three successful ListArchivedWorkflowExecutions calls (filtered record
with memo, terminal cursor, nonmatching status) and InvalidArgument for Running.

Only local absolute `file:///` destinations without query or fragment are
supported. Frontend and Go History must share the directory. Reads load whole
history files and enumerate visibility filenames; this does not establish
large-archive performance, arbitrary URI parity, cloud backends, or Rust
archival writes. Do not infer full RPC coverage from the focused trace.
