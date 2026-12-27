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
