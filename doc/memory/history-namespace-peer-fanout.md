# Namespace mutation peer fan-out

Base `3d2f30b6f` already contains the TriggerNamespaceMutation route and local retry state. Integrate the net diff from that base through the documentation commit on `wip/m2-namespace-peer-fanout`. Squash the range together. The first intermediate commit has misplaced insertions. Keep M2's other routes and background handlers. No new route registration is needed.

[Actions 52280713193](https://github.com/auenkr/temporal-rs/actions/runs/52280713193) passed on `9df8dfcc84b84cf9bfa0b5db77b8ff8f817cfd24`. Go job 161680079571 produced artifact 18045480204. Rust job 161680079359 produced artifact 18044257446 and passed the History and server rustfmt check. The subsequent notes commit removes the branch push trigger. Use the History namespace peer workflow on disposable Actions runners. The inherited direct ReapplyEvents setting disabling transition history broke both CHASM creates in 52278289889. Keep history.enableTransitionHistory enabled here.

Each job starts isolated active and standby Postgres clusters. Only active History changes between jobs. Go peers and the receiver use pinned `6f1263af4e13f70502187053004d4680d582e043`. The direct History client disables gRPC retries. A loopback relay checks source, target, nonempty component IDs and positive attempt. The probe checks both namespace tables, the source CHASM root, per-peer timestamps, attempt counts and byte-stable root on duplicate trigger.

Both jobs observed the same six receiver RPC outcomes across five mutations.

- Shadow match and mismatch each skipped local apply and left both rows absent.
- The relay returned FailedPrecondition after Go Admin committed Created on attempt one. The persisted retry timer released attempt two, which received Duplicate. The root recorded Applied with the previous failure retained.
- Update applied version 2 on both sides. A replicate-only stale version 1 returned NoOpStale and both rows kept version 2 and the updated description.

Production uses the configured Admin client and releases the run lease during RPC. Recheck component state, local resolution, peer outcome and attempt before recording. Keep sibling logical tasks intact. Local success is sufficient for the caller. Each peer reaches its own terminal outcome before component closure.

Evidence covers one remote Go peer with no History replacement. Multiple simultaneous destinations, removed-peer admission, terminal errors, retry exhaustion, cold takeover, Rust receiver behavior and lifecycle telemetry remain unverified. Transport is at least once. The retry probe checks the final root and wire attempts without sampling the intermediate timer row. Existing local CAS and visibility limitations still apply. No live replication was exercised.
