# Eager deployment checks on the selective History base

Apply `1070b4e42` after `42f063d34` and `22bc12f73`. The six-file change is confined to evals. It carries the fixture changes from `347252dcd..bdd94dafa` without replacing the selective runtime, workflow or History trace request encoder. The two Go scenario files match `bdd94dafa` exactly.

The selective base already includes the first 19 scenarios of the earlier 27. The eight additions cover pinned and auto-upgrade under partial grants, a simulated current change, and both History replacement directions after that change. `VersionedEager` stays after the paused, mixed and cancellation controls. Keep the mixed three-item priority order, first and last grants, middle pickup, the two removed commands, survivor event 6 and destination denial. Standalone selectors and the exact mixed takeover request shape remain unchanged.

The combined `history_eager_peers` expectation per side is 30 scenarios, 24 inline grants, 25 Matching starts, 49 completions, two canceled commands and two legacy cross-queue rejections. Each side must show five distinct History processes and stable peer PIDs. The switch is isolated to disposable queue data, with sequential expected-build polls only.

## Evidence boundary

Run `52195287066`, artifact `18010303743`, passed the earlier 27 scenarios on `92815a0c1`. Pinned stayed blue and auto-upgrade moved to green after the first workflow task in both mixed directions and the Go restart controls. Inline events linked 9 → 11 → 12 and queued events 10 → 14 → 15. That evidence predates this reconciliation. M1 owns the selective baseline run `52196983695`, which excludes these eight additions. No additional Actions run was dispatched here. The integration owner should verify the combined expectations on the chosen candidate.
