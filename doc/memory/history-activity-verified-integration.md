# History activity integration: three passing inputs

## Subsequent verified start integration

`t3/history-activity-verified-start` merges two coordinator-confirmed Actions inputs:

- `d4949f7cc052cf4b2c5ec06f78b39217a5282d9e`, run `52062508193` passed the combined administration, by-ID heartbeat/completion and failure/cancellation comparisons.
- `3924fe26e87145a66ead19f8c41320cf191b72ff`, run `52064151940` passed the start race after refreshing cached schedules from finalized event batches. See `history-activity-start.md` for the preceding failure.

Both descend from `ca5365ef`; the heartbeat lookup and terminal probes occur once.
The merged Rust tree matches the start parent. The by-ID helper now schedules
separately so the race can start before polling; existing callers still schedule
then poll. The administration and terminal assertions remain unchanged. The
selector addition coexists with administration's pause helper changes. Full
scheduled-event equality, stale errors, race winner replay and Go takeover remain
required. No forced completion, public controls or live pause-heartbeat work is
included. No duplicate dispatch: the merge itself is untested. The existing
combined job targets three selectors; include `history_activity_start` separately
in future shared validation, with one Go takeover on each leg.

## Original three-input merge

Branch `t3/history-activity-verified-integration` preserves both parent histories.
Merge `7b10a77f616f50874613d1622a99ed98f8b3b39e` has first parent
`ca5365efdd0f2a760f3056ecdcc2041b04357d70` and second parent
`8def12120ff655efd92394a9ba848da7e537a382`. Their merge base is
`68ee3ba3cefa0f70068e454047a03b6a1b0c14d7`. Go stays pinned to
`6f1263af4e13f70502187053004d4680d582e043`.

| Line from merge base, oldest first | SHA | Actions result reported by coordinator |
| --- | --- | --- |
| First parent, heartbeat and completion | `e231246034b62622dc81a483d11d4c3ea3bac3c4` | `52059431782` passed |
| First parent, failure and cancellation | `ca5365efdd0f2a760f3056ecdcc2041b04357d70` | `52059774882` passed |
| Second parent, initial administration fixture | `b3369277b43be1ba4c26a1c01933d68e538dbeb8` | superseded, not used as pass evidence |
| Second parent, stronger administration assertions | `8def12120ff655efd92394a9ba848da7e537a382` | `52059086478` passed |

`evals/cmd/evals/main.go` was the only shared changed path and merged without
conflicts. The Rust tree matches the terminal parent. Its only production
change relative to the base is routing heartbeat through the shared activity
lookup in `engine/activity.rs`. Do not apply the heartbeat commit again.

## Expected parity and limits

- `history_activity_admin`: direct History pause, request replay/conflict,
  masked update, keep-paused reset, restore and unpause. Compare public and
  persisted activity state across both ownership directions. It uses the
  opt-in `history-delete.yml` runner with `config/pause.yaml`, not the deletion
  scenario. `pause_handoff` remains independently selectable.
- `history_activity_by_id`: omitted-run heartbeat and completion on an already
  started activity, wrong-attempt rejection, persisted progress, terminal
  replay and linked completion after Go takeover. The terminal commit factored
  scheduling into `startByIDActivity` after this scenario's passing SHA.
- `history_activity_terminal`: non-retryable failure and requested cancellation,
  premature cancellation, exact typed errors for duplicate and opposite
  terminal calls, event attributes and empty persisted activity map after Go
  takeover. Both by-ID scenarios use the focused production matrix.

The three passing runs are **not** a run of the merged tree. No dispatch was
requested for this merge. After pending results are reviewed, verify all three
selectors at one integration SHA with fresh disposable PostgreSQL pairs and
the same Go peers, retaining executable and takeover evidence. In particular,
recheck the extracted scheduling helper and shared `wantActivity` assertions.
Start-race changes, live pause/heartbeat, forced completion and oversized public
controls are excluded. The merge does not establish parity for those paths.
