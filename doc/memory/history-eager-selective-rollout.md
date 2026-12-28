# Eager deployment checks on the selective History base

Apply `1070b4e42` after `42f063d34` and `22bc12f73`. The six-file change is confined to evals. It carries the fixture changes from `347252dcd..bdd94dafa` without replacing the selective runtime, workflow or History trace request encoder. The two Go scenario files match `bdd94dafa` exactly.

The selective base already includes the first 19 scenarios of the earlier 27. The eight additions cover pinned and auto-upgrade under partial grants, a simulated current change, and both History replacement directions after that change. `VersionedEager` stays after the paused, mixed and cancellation controls. Keep the mixed three-item priority order, first and last grants, middle pickup, the two removed commands, survivor event 6 and destination denial. Standalone selectors and the exact mixed takeover request shape remain unchanged.

The combined `history_eager_peers` expectation per side is 30 scenarios, 24 inline grants, 25 Matching starts, 49 completions, two canceled commands and two legacy cross-queue rejections. Each side must show five distinct History processes and stable peer PIDs. The switch is isolated to disposable queue data, with sequential expected-build polls only.

## Evidence boundary

Run `52195287066`, artifact `18010303743`, passed the earlier 27 scenarios on `92815a0c1`. Pinned stayed blue and auto-upgrade moved to green after the first workflow task in both mixed directions and the Go restart controls. Inline events linked 9 → 11 → 12 and queued events 10 → 14 → 15. That evidence predates this reconciliation. M1 owns the selective baseline run `52196983695`, which excludes these eight additions. No additional Actions run was dispatched here. The integration owner should verify the combined expectations on the chosen candidate.

## Retained deployment trace review

Apply `87b35e14f` on top of `521112256`. No producer or runtime changes are required. The review found that the earlier checker counted rollout workflow completions without requiring a terminal response after the activities. Stable and partial cases could omit the terminal response altogether. A duplicated initial workflow completion could mask a missing final one on some paths. Existing deployment field checks and delivery counters rejected simple mismatches and duplicates, but an internally consistent pair of activity rows could reuse another schedule event.

The added check requires the exact sequential RPC order for each of the ten deployment cases, a common run ID, the expected phase, deployment and build, one inline delivery and one queued delivery, and their distinct attempt-one schedule IDs. The final successful workflow task completion must follow both activity completions. The trace records activity commands only. It cannot distinguish a workflow close command from another empty workflow task by itself. The producer's successful workflow result and closed-history checks remain essential.

Actions replay `52198318698` used the retained `evals` artifact `18010303743` from `52195287066`. Both Python files compiled. The deployment validator accepted all ten original traces per side and rejected nine mutations per trace for the expected assertion, 180 rejections total. Mutations cover wrong deployment, wrong terminal build, missing or early terminal response, wrong terminal run, duplicated pickup, duplicated grant, repeated completion and schedule ID aliasing. The 30-case checker runs these same controls in memory. The replay exercised only the shared deployment subset from the earlier 27-case artifact. It did not produce new cluster evidence or verify a combined 30-case run. The temporary replay workflow was removed after verification.
