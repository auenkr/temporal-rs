# Activity stack: source audit and one combined verification plan

This is a source audit, not a green CI report. The four existing runs are
the first evidence to collect. Do not re-dispatch them just to build a stack.
All branches share `68ee3ba3cefa0f70068e454047a03b6a1b0c14d7` as their base.

| Scope | Tip | Reported Actions run |
| --- | --- | --- |
| Administration, independent | `8def12120ff655efd92394a9ba848da7e537a382` | `52059086478` |
| Heartbeat and completion | `e231246034b62622dc81a483d11d4c3ea3bac3c4` | `52059431782` |
| Failure and cancellation, on heartbeat | `ca5365efdd0f2a760f3056ecdcc2041b04357d70` | obtain by exact head SHA |
| Start race, on terminal | `03f2c4a01259c036b22397209cc8419968fb497f` | `52060282331` |

Integrate the start tip once, not three copies of its ancestry. Bring in
both administration commits via its tip, not just its final assertion patch.
Keep all four selectors in `evals/cmd/evals/main.go`. The admin lane uses
the paired deletion runner with an opt-in input and `config/pause.yaml`;
the other three use `evals.yml` and the focused production matrix. The
terminal scenario supplies `terminalStatus` used by start. The heartbeat
file supplies the scheduling helper used by both. On an integration branch
retain any later fixes from the earlier tips explicitly: a new fix on an
ancestor branch is not automatically in the start tip.

## Consumer and ordering risks

- Go `matching_engine.go` and Rust `client/activity.rs` build tokens from
  scheduled attributes, attempt, clock and versions. They forward heartbeat
  details, workflow type/namespace and retry policy to the worker. Go's
  `recordactivitytaskstarted/api.go` returns early on matching request ID:
  those optional fields and versions are absent/default on replay. Preserve
  the event, scheduling/start times, priority, attempt and original clock.
  The full first response still matters. A direct replay does not simulate
  losing a response between History and Matching. First-response Nexus context
  and merged non-default priorities are not proven by this fixture.
- Matching drops typed NotFound, TaskAlreadyStarted and ObsoleteMatchingTask.
  A future ID must not turn into a drop just because the cache is behind.
  Go checks running state, missing ID versus next event ID, then loads the
  scheduled event **before** request conflict or stamp validation. For an
  existing start, a different request wins over a bad stamp; the same ID
  replays despite a bad stamp. Rust still loads the event later and rejects
  unsupported versioned polls earlier. A missing event plus a conflicting
  start may therefore return a different error. Do not claim this case.
- By-ID lookup distinguishes empty ID, missing ID and a bad scheduled token.
  A by-ID token skips the attempt comparison, not version checks. Go allows
  forced by-ID completion before polling; Rust's shared `valid_attempt` still
  requires a start. This is a separate gap, not evidence against a started
  activity. A future scheduled token in `activity_failure::find` returns
  Unavailable without the start handler's explicit reload; the stale attempt
  probe is not a future-token test. Sharing `find` also clones ActivityInfo
  on heartbeat; watch the cost for large heartbeat payloads.
- With options supplied, explicit nonexistent ID and no mask, Go collects
  the ID before mask validation and looks it up afterwards. Rust `select`
  resolves it first. Expect Go InvalidArgument versus Rust NotFound in this
  combined-invalid case. Do not generalize to an unmatched type, which Go
  rejects before checking the mask. The administration test supplies a mask.
- The tightened shared `wantActivity` is used outside the direct admin lane;
  retain `pause_handoff` and public activity coverage when integrating.

## Retry safety

`workflow/cache.rs` keeps the permit through mutation and persistence. Only
`release()` restores clean state. Dropping the first stale lease before
reacquiring avoids self-deadlock and forces a reload. Another writer may win
in between: re-evaluate the running state, ID, request and stamp from the new
lease. No clock allocation, limiter replacement or start mutation should
precede that reload. The legacy missing-clock fallback allocates a fresh clock
on replay; do not require stability for old rows without a stored clock.
Go retries at handler level with backoff, Rust reloads immediately. Neither a
permanently future ID nor a two-client gate proves a real stale-cache repair.
The gate synchronizes issuance, not execution under the server lock. The
current race uses distinct IDs and sequential winner replays; simultaneous
same-ID retries and response loss remain additional fault cases.

## Combined gate after the pending runs finish

1. Collect exact SHA, attempt, conclusion, first failing step, baseline and
   candidate reports plus takeover log lines. A baseline failure blocks
   attribution to Rust. A successful run on an ancestor does not validate
   its descendants. Check the focused scenario actually ran, not just a
   successful workflow wrapper. Keep the original Go pin and lockfiles.
2. Once an integrated SHA is approved, use **one** disposable Actions job.
   Build Go server, schema tool, eval binary and locked Rust server once.
   Run the temporal-history shard tests including `activity_round_trip_with_a_real_shard`,
   `activity_slots_survive_duplicate_start_and_release_retry` and activity
   control, plus Matching activity token and dispatch tests. Do not assume
   the current paired jobs run the Rust unit suite.
3. Reuse those binaries, not databases or processes. For `history_activity_admin`,
   `history_activity_by_id`, `history_activity_terminal`, `history_activity_start`,
   `pause_handoff`, `workflow_activity` and `limiter_dispatch`, create a fresh
   PostgreSQL persistence/visibility pair per leg. Run all Go, then Rust
   History only with Go Frontend, Matching and Worker. Set the scenario's
   own config and explicit implementations; avoid the default broad matrix.
   Use the existing public Frontend activity lane separately if its required
   standalone configuration is unavailable. Verify initial executable paths
   and PIDs from JSON and each replacement from `history takeover` logs.
4. Repeat the race on fresh workflow IDs with the original owner restored
   before each repetition: the scenario ends on Go, so merely increasing
   iterations in one cluster would silently lose Rust coverage. Require one
   initial success, typed loser, stable replay and unchanged transient state
   after takeover. Record same-ID concurrent retries, retry-attempt heartbeat
   delivery and in-flight lost-reply testing as unverified unless exercised.
5. Archive paired reports and first divergent RPC/status/event before changing
   expectations. Do not compare raw UUIDs, timestamps or clocks across legs;
   require exact equality within each workflow across replay and takeover.
   Approval requires all included legs on the same SHA. No replication,
   failover, production data or deployment is part of this gate.
