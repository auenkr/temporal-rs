# History direct inspection and sticky takeover: integration review

Base `68ee3ba3` (`wip/m2-history-wave2`); Go submodule `6f1263af`.
The five remote tips form one linear stack. Apply the tested prefix once,
not five copies of the cumulative diff. No production code or schema changes.

| Tip | Scenario | Actions run | Last coordinator report |
| --- | --- | --- | --- |
| `c3572bfa` | `history_shard_admin` | 52059125947 | queued |
| `a2db80e4` | `history_inspection` | 52059431795 | passed |
| `4cce1c28` | `history_mutable_poll` | 52059750732 | queued |
| `8f0ec60e` | `history_sticky_reset` | 52060070604 | queued |
| `19fa99d0` | `history_sticky_loss` | 52060357540 | queued |

This is a snapshot, not a live status check. The first tip includes two
superseded drafts (`21c0f8e7`, `dd0ef8c1`); do not test or land them alone.
Each caller selects one scenario, so inspection passing does not certify shard
administration or the later stack. Check existing run conclusions before any
rerun. `history-delete.yml` is shared: keep deletion as the no-input default,
preserve each caller's input and the poll-only dynamic config. The newer loss
scenario reuses reset's worker fixture and cannot land without it. If dropping
a failing suffix, use its parent tip. When reverting integrated changes, undo
loss before reset and preserve unrelated workflow and scenario registrations.

## Evidence to retain

For each run record head, conclusion, job ID, `go.json`, `rust.json` and both
`.trace` files. Check the exact selected scenario and distinct initial service
PIDs/executables. The manifests describe startup, not all subsequent owners.
Look for replacement History PID and binary in `SwapHistory` output; the
scenarios compare peer PIDs. Direct History RPC traces require port 7234.
The SDK, raw polls and signals run through Go Frontend. `report.Compare`
compares pass/fail and timings, not byte-for-byte traces. The assertions in
each run compare invariant fields, SQL and responses; the paired databases
do not share run IDs, timestamps or shard owner strings.

## Sticky replay audit against pinned Go

- `api/resetstickytaskqueue/api.go` returns Noop. A reset on a running ordinary
  workflow clears the cache only. The reset fixture checks SQL record version,
  next ID and execution data across explicit/current resets and takeover. A
  force reload between reset and signal would invalidate the routing test.
- `api/recordworkflowtaskstarted/api.go` clears stickiness on off-queue starts.
  Sticky replay begins at the last completed task's started ID plus one; normal
  replay begins at 1. The reset fixture checks first/last event, triggering
  signal and attempt. The 15s normal poll is shorter than the 30s sticky timer.
- `transfer_queue_active_task_executor.go` retries an unavailable sticky worker
  on the normal queue with the original TTL. `workflow_task_state_machine.go`
  does not increment attempt on schedule-to-start timeout. The loss fixture
  separates original-schedule delivery from timeout plus a new normal schedule
  by event IDs, timeout type, replay and persisted routing. It requires the
  replacement to observe the task before expiry; a slow swap that misses that
  window is inconclusive for timer inheritance, not proof of a Rust defect.

## Remaining rollback and replay gaps

Both sticky directions use **different runs**. Rust -> Go exercises reading
Rust-written state, but neither sticky probe takes one run Go -> Rust -> Go
after a Rust mutation. Inspection does a same-run round trip on a closed run,
not a pending sticky task. For rollback confidence, keep one open run and
one Go worker cache, have Rust consume and complete a sticky task, then restore
Go before the next signal. Check the exact prior started ID against the saved
completion, contiguous event IDs including all pages, signal uniqueness and a
successful final SDK replay/result. The current raw poller uses the response's
own previous ID, does not execute workflow code or validate every interior
event, and terminates the loss probe with a task outstanding.

No probe simulates a stale worker returning with an old token, process death
after task start, exclusive session binding, multiple History hosts or abrupt
shutdown. Missing-poller fallback is inferred from delivery and history, not
captured at the Matching RPC boundary. Preserve these distinctions when
reporting parity; no production rollback or rollout is implied.
