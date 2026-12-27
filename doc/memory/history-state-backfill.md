# ReplicateWorkflowState: remote root and competing termination

Branch `t3/history-state-backfill` extends `fbb653a42`. Paired Actions
`52054904953` passed both jobs at `a73e9812de73eed2b83ab5a9d8e4d864a2d8ecd5`.
`9b7c0b348` only wraps one error string with rustfmt. The earlier same-history
receiver also passed full CI `52045077392` on `40a2e2684`.

Use `history-state-backfill.yml`, `EVALS_SCENARIO=state_backfill`,
`HISTORY_BACKFILL=true`, `RESTORE_RUST_PEERS=go` or `receiver` and
`config/global-restore.yaml` with transition history off. Each Actions job
creates two disposable PostgreSQL pairs. The source is pinned Go
`6f1263af4e13f70502187053004d4680d582e043`; only standby History changes.
The relay gates shard 1 stream delivery and forces single-batch pages through
the real Go Admin RawHistoryV2 endpoint. Standby receives direct History RPCs
on 8234. The final check replaces only that process with Go.

- Missing root: reject the first fetch with InvalidArgument, exact text
  `snapshot fixture interrupted`. No mutable state becomes readable. Retry
  fetches start/schedule and termination, including an empty terminal page.
  Repeating the direct delivery does not start another fetch. A new passive
  run needs its own namespace binding for close-task retention before replay.
- Divergence: seed the standby with the same real start/schedule prefix and
  a synthetic version-1 losing termination. Move namespace ownership 1 → 2
  → 11, terminate the source at 11, then attach transition (11,3) to the
  source snapshot. Go fetches the suffix (2,4); Rust fetches (0,4) to also
  compare the stored prefix before forking. Both keep the old branch and
  publish the higher-version termination. History can lag the Frontend
  namespace refresh; retry only that explicit Unavailable, never accept a
  future epoch. Fork replay can synthesize a plain CHASM root before applying
  the source root. It must not silently discard components.
- Both jobs reload the database state and local history, check exact execution
  and current pointer counts, tree counts 1 then 2 for the competing run,
  decode all branch events including ancestors and compare them to the two
  expected histories. Retry and Go takeover retain the same two branches,
  next event ID 4, and the unrelated imported run with one branch.

Coverage is intentionally narrow: independent three-event terminated roots
with two batches and a plain workflow tree, not arbitrary snapshots. No
continued runs, parents, reset ancestry, changed HSM/CHASM children, pending
activities or reapplication of external inputs. The retry fault precedes
publication, not a crash between history append and mutable-state CAS.
Rust uses a fresh local root branch ID; Go may reuse the source ID. This
does not establish byte-identical branch tokens across clusters. The shared
`rebuild_fork` extraction matches M2 Wave2 `5288f0730`; retain its other
replication module declarations during integration.

## Completed and failed roots

`t3/history-state-closed-roots` extends `4efd2dc74` without import changes.
Broader CI `52055211798` passed the preceding termination implementation
at `9b7c0b34843c60a532f9fb0e4160290091c4558a`. The new controls at
`f80243ead` passed pinned Go and reproduced the previous Rust rejection
on the first completed root in `52058252566`. Paired `52058330746` passed
both jobs at `1d74b36733f6fe05207a2752608daad81f62b846`. Full CI
`52058405742` passed on the rustfmt-only follow-up
`747723470ba36cff87689418e0abe60d481b0155`, including the default PostgreSQL
service swaps and isolated Worker comparisons; optional Matching coverage
and acceptance were skipped.

The same two-cell fixture now polls real Go workflow tasks. It returns
either a binary result or a nonretryable application failure with the run ID
in its details. For the two-task cases the first reply forces a new task.
One task produces five events in batches [2,1,2], two produce eight in
[2,1,2,1,2]. The receiver validates schedule/start/completion references,
terminal status, linked task ID, no successor and the full event sequence
before publishing. Only missing, single-version roots gain these layouts;
the three-event termination and divergent termination checks still run.

Each added run was absent on standby, fetched through one paginated Admin
read sequence, then delivered again without another fetch. Database reloads
showed next event IDs 6 or 9, the expected closed status and a single owner
and branch. Full local events and decoded SQL nodes matched the source,
including result or failure details, after both deliveries and again after
Go took over standby History. No support is inferred for longer task chains,
alternative batching, completed/failed forks, retries with a successor,
activities, signals, children or other unsupported snapshot shapes.

## Repeated task chains

`t3/history-state-task-chains` extends `d4cbf94d4`. Paired Actions
`52068844755` passed 2/2 on formatted `bbbc9233b4d111b7f65516a4533cfa79ad8c7d66`
(Go job 160998740315, only standby Rust History job 160998740671).
Implementation and controls `673140f71`, Actions formatting `a5c7e787b`,
then the paired workflow trigger and focused test. The same gated,
one-batch-per-page fixture above was used. No import path changes.

The receiver no longer enumerates accepted task counts. A start and schedule
batch must be followed by a singleton task start and a batch containing the
linked task completion and either a schedule or the declared terminal event.
Only a schedule permits another cycle. Check consecutive IDs, versions,
typed attributes, backreferences and the exclusive end before publishing.
The earlier three-event termination path remains separate. A 64-task Rust
test passed in the paired job, checking bad links, premature close, missing
or empty batches, wrong close status, successor and events after closure.

Both implementations received completed and failed roots with 1, 2, 3, 7
and 17 workflow tasks (5, 8, 11, 23 and 53 events). Each root was missing
before the first delivery. Retry made no additional Admin fetch. After the
Go takeover the fixture verified each root, delivered its snapshot again,
required no refetch, and reread SQL and local events. The 53-event runs
kept their original destination branch IDs and 1|1|1 execution, current and
tree counts. Results and application failure details matched Go. Prior
interrupted fetch and divergent termination controls also passed.

These are single-version, nonfork completed/failed roots. Arbitrary batch
boundaries, signals, activities, task timeouts, child runs, successor chains
and completed/failed forks remain outside the verified grammar. A successful
17-task live test is not a throughput or maximum-history-size claim.

## Closed retry and continue-as-new successors

Actions 52073220550 passed both state_backfill jobs at
`719a9c8b356e3d78403a4173f6bbfbf065d0ec80` on t3/history-state-successors.
The all-Go control and the Rust standby History swap each used Go source
History at 6f1263af4e13f70502187053004d4680d582e043, PostgreSQL and a
cold Go takeover. Both malformed batch and successor link tests passed.

The initial control in 52071956032 found 1|0|1 execution, current and tree
rows for a linked failed predecessor. Go's NDC new-workflow manager bypasses
current when a completed snapshot already names its successor. Creating the
predecessor as current even briefly would resurrect it. Both corrected jobs
required NotFound on current-only lookup between deliveries. The receiver
loads the predecessor by run ID and checks status, chain identity, forward
link and version before creating the completed successor as brand new.

Each run had five events. Retry used attempt 2, the continued application
failure and a two-second delay. Explicit continue-as-new used attempt 1
and also had a delayed schedule (about 980 ms and 971 ms respectively).
Allow the start and schedule in separate batches for delayed successors.
Each run fetched remote history once. Replays before and after takeover
preserved both SQL histories, links, inputs, results and sole successor
ownership without another fetch. Existing interruption and fork checks passed.

Coverage is predecessor-first, two closed runs, same version, no transition
history. Reverse delivery, existing competing current runs, cron, open runs,
multi-hop chains and forks of these pairs remain unverified.
