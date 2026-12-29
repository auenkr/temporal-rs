# Standalone activity start conflicts and reuse

[Paired run 52555258891](https://github.com/auenkr/temporal-rs/actions/runs/52555258891)
passed on 6e9f96918 from 4c4ff3482. Go was pinned to
6f1263af4e13f70502187053004d4680d582e043. One build ran
history_standalone_policies once per History implementation on separate
PostgreSQL databases with Go Frontend, Matching and Worker. Both traces
contain all three scenario markers. The paired comparator and service
binary checks passed. The final wrapper switches to manual dispatch only.

Go chasm/lib/activity/handler.go maps policies and builds a Link.Activity
for every successful start. service/history/chasm_engine.go resolves
running conflicts separately from closed reuse. Rust previously returned
NotPorted for explicit UseExisting and RejectDuplicate and omitted the
response link. Keep the existing request-ID check first and preserve both
Frontend defaults.

* A competing request with a different queue defaults to Fail. UseExisting
  twice against the same running ID returns its original run and link,
  Started false and no eager task, even with RejectDuplicate set.
* After completing the original eager task, RejectDuplicate returns
  AlreadyExists with the original start request ID and run ID. Replaying
  the original request ID succeeds on both sides of completion.
* Each rejection or reuse compares the current pointer including xmin,
  execution rows and CHASM nodes with the prior read-only SQL snapshot.
  Default AllowDuplicate then creates a distinct second run. Both rows
  remain and the first result is readable. The second eager task completes.

Scope excludes attachment of callbacks or incoming links, delayed starts,
AllowDuplicateFailedOnly, concurrent races, Rust Frontend and ownership
replacement. The returned activity link does not enable incoming links.
