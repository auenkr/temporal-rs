# Explicit namespace and Admin composition for History scans

On base e6449fc6f, PersistentBranches::with_retention takes a namespace
registry, the current cluster's Admin service and the dynamic configuration
collection. Its result fits the existing History scanner registration.
The plain inventory still has no Admin client. The server keeps its
isolated SQL database, disabled verification requirement and stock guards.
No selector, default, poller or live deletion was added.

The binding forwards SQL page tokens and branch deletes. It calls History
once per describe and checks the verification flag after success. Only
completed database state can proceed. The database namespace ID, workflow
ID and run ID must match the branch. Registry.by_id resolves the namespace
name and retention, including read-through on a cache miss. The current
execution data buffer and retention feed the existing strict age comparison.

* A missing execution or namespace from History still reaches the orphan
  deletion decision. Registry NamespaceNotFound after success skips Admin.
  Generic registry NotFound becomes an internal inspection error to prevent
  the caller from deleting a branch on a lookup failure.
* Other lookup errors propagate. A mismatched target fails before Admin.
  Admin errors remain warnings as in pinned Go. The next scan can reconsider
  the execution. No automatic retry loop was added.

[Actions 52593356984](https://github.com/auenkr/temporal-rs/actions/runs/52593356984/job/162740291686)
at 6dc2bd1b1 passed the pinned Go age, boundary and eight retention cases,
the Rust composition comparison and 36 Worker tests with three ignored.
The job failed at two rustfmt differences. Artifact 18173794894 contains
the Go inputs and expected Admin requests.
[Formatting 52594213677](https://github.com/auenkr/temporal-rs/actions/runs/52594213677/job/162743250980)
passed at 3c6fe15e3 after applying only the two suggested Rust line wraps.
The functional and formatting results are separate.

The comparison used an in-memory SQLite execution manager, actual namespace
registry with a synthetic backing store, mock History and recording Admin.
It checked disabled verification, live buffer changes, cache-only and running
states, exact requests, mismatched identity, and distinct missing-state and
registry errors. It exercised the inventory describe interface directly.
It did not run a live poller or issue an Admin request against a server.
