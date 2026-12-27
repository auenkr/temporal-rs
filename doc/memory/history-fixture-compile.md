# History fixture compile gate and type audit

`f75c6f22` moves the existing `go build -o ../bin/evals ./cmd/evals` into
the first build step of the reusable `history-delete.yml` job. Every paired
caller compiles all scenario registrations, including unselected ones. Both
legs reuse that binary. A compile failure skips server and SQL tool builds,
schema setup, Go takeover, Rust build and Rust takeover. PostgreSQL is still
a job service and starts before steps. No extra job, build or dispatch.

Source review at `55ea9e93`, pinned Go `6f1263af`: both modules use Go 1.27.4,
SDK v1.51.0 and the same API revision 870a9983c75f. The mutable poll probe was
the only fixture in this stack constructing a server error then accessing its
concrete fields. `dc4b0ed6` checks the concrete CurrentBranchChanged pointer
before setting the transition and comparing the complete status protobuf.
Inspection uses checked assertions on FromStatus; shard and sticky reset use
gRPC status codes/messages. Sticky loss reads generated event attributes;
roundtrip uses the single-result NewWorkflowReplayer, as in pinned Go's
scheduler replay tests. No additional analogous constructor issue found by
inspection. This is not a substitute for compilation.

Corrected heads: mutable `dc4b0ed6`, reset `6ea92a91`, loss `1a312b67`,
roundtrip `55ea9e93`. Coordinator reported runs 52061111079, 52061111193,
52061111125 and 52061111204 queued. Match each by head SHA, not ordering.
Those runs predate this step reorder. Preserve them; check the new gate on
the next necessary paired run rather than rerunning for this change alone.
