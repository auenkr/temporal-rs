# Offline namespace resource reclamation

After M7 parent afbe462a2 (including 88ddf53f2 and 52d98d235), pick df2b1f5f1 and c3e6fdd00 from wip/m6-reclaim-pick. Skip the development branch wip/m6-reclaim-child and its duplicate context.rs patch. The first pick keeps both parent and reclaim module exports. The second scopes a deprecation allowance to the parent reuse policy specified by pinned Go deletenamespace/workflow.go line 70. Run 52247779957 passed both replayers and exposed this lint.

Actions 52248882904 passed on c3e6fdd008a2de8634c4d4dd66a9d3e6139032a8, job 161575240058, artifact 18032055444 (reclaim-mock). Pinned Go 6f1263af4e13f70502187053004d4680d582e043 ran ReclaimResourcesWorkflow with mocked activities and a mocked execution deletion child. Rust checked command order, local arguments, child ID, input, header, timeouts, retry and visibility options, result or error against the fixture and Go outputs. Rust and the pinned Go SDK each replayed the same five Rust-generated synthetic histories. Formatting, two Rust unit tests and temporal-worker library and reclaim_child Clippy passed.

- Empty visibility skips the execution child and ensure activity.
- Populated visibility passes count five with default config and propagates four successes and one error.
- Delay adds seven seconds after the visibility check. All cases first wait three seconds of cache refresh plus two seconds.
- Remove accepts an update, cancels the active timer and returns the Go reply before the final mock activity. Enable SDK metadata in the harness to expose protocol commands.
- Blocked visibility converts the nonretryable NoProgress activity cause to a retryable workflow failure retaining count one. No final deletion activity is scheduled.

No live registration, database access or deletion. This checks selected command fields and replay compatibility, not byte equality of all commands. Legacy version branches, a live update race, execution deletion internals and production activities remain unverified. The parent and child have independent offline harnesses.
