# Closed sender snapshots with outgoing signals

Use `history-state-backfill.yml` with `cancellation=signal-outgoing`.
This is a Go History source with Go and Rust receivers. It is distinct
from `signal-pending`, which tests **incoming** request IDs on the target.

## Durable evidence

The fixture observes inserts into `signal_info_maps` in the disposable
Actions PostgreSQL database. This records the committed protobuf even
when the transfer finishes before a second RPC could observe it. It does
not change the queue, command, history or mutable-state rows. Two real
Go senders signal the same running destination:

- The normal sender initiates at 5 in batch 4. Match the original
  `SignalInfo.request_id` to the destination's event, then check that
  acknowledgment 6 references 5 and the sender's pending map is empty.
- The other sender issues signal and complete in one workflow task.
  Close 6 is **not** an acknowledgment. Compare its persisted map with
  the original insert and verify only the normal sender reached the
  destination. Replay the closed snapshot twice, checking ownership,
  history reads and the destination separately.

## Why the Rust guard matters

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` creates the UUID in
`api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1444`.
`workflow/mutable_state_impl.go:5744` stores it in `SignalInfo`, not in
the initiation history event. `transfer_queue_active_task_executor.go:741`
stops a closed sender before delivery. `workflow/task_refresher.go:587`
skips outgoing signal generation for completed runs. Missing-run snapshot
recovery loads sanitized state (`ndc/workflow_state_replicator.go:1846`).
These paths are relative to `go/service/history`.

Rust `workflow/mutable_state/rebuild.rs:179` generates a fresh request ID
and a signal task during ordinary event replay. Applying the full snapshot
afterward is insufficient: `workflow/pending.rs:230` skips replacement
when both update transitions are absent. The focused fixture disables
transition history. Accepting that event layout by itself could therefore
persist a different UUID and generate work Go would not recreate.

Keep the closed-history shape and nonempty `signal_infos` guards until a
snapshot-specific path can verify initiation ID, batch, version and target,
restore the exact durable UUID and avoid creating a new signal transfer.
Do not infer an acknowledgment or a right to resend from a retained row.

## Focused result

[Run 52868963870](https://github.com/auenkr/temporal-rs/actions/runs/52868963870)
on `c5a569005` passed 24 Rust tests and both comparison jobs. Go restored
the original pending protobuf and replayed without a second fetch. Rust
returned `Unimplemented: unsupported remote snapshot close` twice before
any remote read or execution, owner or history write. The destination
remained absent on standby; only the acknowledged signal appeared on the
active destination. This is a verified rejection, not recovery parity.
