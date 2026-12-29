# System Worker namespace replication cleanup

The December combined branch keeps this fixture in `evals/worker/testdata/namespace_cleanup_test.go`. It uses unexported methods on Go's Replicator. Full CI overlays it into the pinned Go package and compares all five rows with the Rust test output. Compiling the fixture alone under the evals module leaves Replicator undefined.

Base b11f702fd. Pick 5612901ce then a5dac28a1 together (the second preserves persistence errors). Skip branch-specific CI 62861ecb5 and cd4625eca. No startup or History edits. Existing worker-batch wiring calls replicator::run when TEMPORAL_WORKER_NAMESPACE_REPLICATION=true with global namespaces enabled. All Worker ring members need the consumer. No new dependency or registration.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 service/worker/replicator/replicator.go returns the attempted cutoff even when DeleteMessagesBefore fails. Rust previously retained the old cutoff on every error, retrying deletion on equal or regressing acknowledgments. The per-loop watermark now advances on a delete attempt but not an ACK read error. It is neither durable nor confirmation of deletion; cleanup can wait for another advance or restart.

Actions 52220040692 job 161483574852 at cd4625eca passed Worker rustfmt, five Go cleanup tests and seven Rust replicator tests. The runner copied evals/worker-namespace-cleanup/cleanup_test.go into the pinned Go package and diffed five rows (attempted, error, cumulative delete calls) against Rust:

    read failure    5 true 0
    delete failure 10 true 1
    unchanged      10 false 1
    regression     10 false 1
    advance        12 false 2

Initial run 52219411928 obtained the Go trace but failed Rust compilation on the persistence error type; it is not parity evidence. Failures are injected at the queue boundary, not a live cluster outage. The existing SQLite test covers actual successful deletion. No live startup or cross-cluster interoperability claim.
