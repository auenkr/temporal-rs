# Restore with namespace ring placement

Manual worker-restore-live.yml path `ring` runs the isolated Rust owner with pinned Go peers. Base 32028b586. The existing paired transport mode retains per-host placement. No production startup or runtime change.

## Why the old job waited

[Run 52592925705](https://github.com/auenkr/temporal-rs/actions/runs/52592925705/job/162738793303) logged namespace cfc74345-164e-48a2-b5dc-0716377ce845 at 19:15:39.459 UTC during initial resolver startup. Global::components accepts only the control namespace in that manager. The Worker resolver reported both 127.0.0.1:7239 and 127.0.0.1:9239 at 19:15:39.479. The early insufficient-host warning lasted only until discovery and does not explain a 90-second wait.

The pinned Go per-namespace algorithm and Rust Allocation::resolve both request LookupN by namespace UUID, with worker.perNamespaceWorkerCount defaulting to one. The service ring uses 100 points and address identities. Replaying the old UUID and addresses with Go ringpop and Rust HashRing independently selected 127.0.0.1:7239. That Go bootstrap host handled replication but had no scoped control poller. The Rust host at 9239 had zero allocation in the converged ring. This explains the timeout from the fixture layout. The historical allocation is reconstructed from logs, not a direct observation of a poll request.

## Live evidence

[Run 52597315516](https://github.com/auenkr/temporal-rs/actions/runs/52597315516/job/162753897545) passed on a1401b525 with artifact 18176214294. The final branch keeps runner formatting and restores manual dispatch. The Go fixture selects a loopback Worker port using the fresh control UUID before launch. It never modifies the namespace ID, replica count or resolver. A disposable diagnostic after the real Rust allocation records both the historical replay and live decision when the bootstrap host and second member are present.

For b90a97b7-b50b-4c3d-aaeb-c9a7c59c69fa, Go selected 127.0.0.1:9243. Rust reported count 1 and local allocation 1. Matching saw sole workflow and activity pollers temporal-system@rust-global-21176@evals-restore-control. Both activities finished on attempt one. Restore 094d81f1-4b9b-46df-bf27-f5299a2516b1 completed on both clusters. Each Go Frontend recorded three exact successful refreshes after both PostgreSQL execution stores contained the seed runs.

This verifies stable ownership with a known eligible host. A heterogeneous ring can still assign a queue to a host without the scoped registration. The fixture does not establish reassignment after host loss, arbitrary address coverage, or stock polling readiness.
