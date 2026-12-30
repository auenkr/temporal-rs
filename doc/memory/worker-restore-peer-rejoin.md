# Standby rejoin after restore completion

Manual worker-restore-live.yml path `peer-rejoin` extends 347eadc29. [Actions 52623993291](https://github.com/auenkr/temporal-rs/actions/runs/52623993291/job/162845353518) passed at 3f3f44249 against pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18189705601](https://github.com/auenkr/temporal-rs/actions/runs/52623993291/artifacts/18189705601) retains receiver logs, SQL checkpoint snapshots and lifecycle output. Run 52622837608 stopped at a Go fixture variable collision before either live arm started.

Both arms retained the one-of-three checkpoint through exclusion and a fresh SQL heartbeat. The active cluster completed at config version 3 while the standby retained RUNNING at version 2. The scoped workflow had closed and its SQL activity rows were gone before UpdateNamespace restored standby membership.

Both Admin reads then returned version 4 with the same namespace UUID, both replicas and active unchanged. The full restore protobuf matched the pre-rejoin active record including restore ID, start and close times. Standby convergence was first observed about 1.006 seconds after initiating the update in each arm. This includes polling delay.

* Go restore e7a2fd6d-7331-457e-95b6-ddf3e32f671d passed in 69.79 seconds.
* Rust restore 94d547a6-840b-49ea-9260-7a0cb43298ac passed in 71.64 seconds.

At convergence and twice more five seconds apart, the latest scoped run remained the original closed run with 18 history events, no pending activities and zero activity_info_maps rows. The Operator job remained parked. Exact handler ingress and success tuples remained three on active and only the original pre-exclusion one on standby. Rejoining propagated completion without replaying the other two refreshes.

This covers a settled rejoin and a ten-second observation window with live Go Frontends and disposable PostgreSQL. Go uses scoped registration and Rust uses explicit discovery through normal startup. No stock guard or runtime change. Late retries beyond the window and rejoin during an outstanding RPC remain untested.
