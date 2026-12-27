# ReplicateEventsV2 integration and verification ledger

Source review only, 2026-12-27. No additional dispatch while the two direct
checks are pending. Pinned Go: 6f1263af4e13f70502187053004d4680d582e043.

## Exact dependencies

- Both branches fork from `t3/history-ten-verified` at
  `027c447cf1b874b16bf434b15c4fb7c5cf9609bc`. Nine pairs passed 52063485929
  and signal removal passed 52063818032 separately. Neither proves replication.
- `wip/m2-history-ten` at `c25f5ba0fcb1aa8ef6ea253a8eb05918764b5da8`
  already contains that base via `7997528289f4cb65e3be37c58f25fc36ec8b62b5`.
  Preserve its ten-case runner. Do not reapply signal removal or replace files
  wholesale. Its main.go selector edits and handler.rs edits near line 508
  leave the remove-signal anchor and generic workflow dispatch guard site intact.
- Disabled: `t3/history-replicate-v2-disabled` single commit
  `0cb66d539bd877eb3569f08e357cec8b8a026a12`, run 52066411041 queued at
  last report. Only production change: ReplicateEventsV2 checks global mode
  before namespace validation and routing. No enabled-path engine changes.
- Enabled: `t3/history-replicate-v2-enabled` requires both
  `5dd6f674ba07d588a8c4f5237dcd92cd65fcf82f` and then
  `bda2faa6230203088cc5eb0f7aca5fce01f1d7cf`. Run 52066685092 failed at
  startup; replacement 52066818436 queued. Keep caller `actions: read` for
  the reusable bootstrap job and `history_case` under workflow_call inputs.
  No dependency on the disabled guard. M2's reviewed tip has no delta from
  the base in namespace-smoke.yml, replication_poll_live.go or history-remove-signal.yml.

## Verification after pending results

1. Check disabled artifact `history-replicate-v2-disabled` for exactly
   `history_replicate_v2_disabled` on both sides, Go peers, direct 7234,
   four exact Unavailable responses per side and unchanged execution/history.
   This uses matrix.yaml, not global-restore. **On any other branch** the
   history-remove-signal workflow defaults to signal removal, even on manual
   dispatch. For combined verification explicitly select the disabled scenario
   in a disposable paired runner or add a dedicated input first. It is not
   automatically part of M2's ten cases.
2. Check both enabled caller jobs. Only fixture `replicate-v2-enabled` in
   the `poll-*` block maps poll-sender to receiver; verify runtime mode in
   logs, not the matrix label. Expect Go active, Go then Rust standby History
   across independent jobs, exact empty-request InvalidArgument, twelve distinct
   runs each with two OK deliveries on 8234, unchanged SQL nodes and database
   state, two events and next ID 3. Check both waves and shard reacquisition.
   Ordinary `history_case=replication_poll` still varies the sender (52044497341).
3. After both pass, apply the independent deltas above to the reviewed M2 tip
   and verify the combination on disposable Actions. Use the enabled caller,
   not standalone replication_poll. Separately run namespace-smoke with
   global_restore=true and one history_case per run: `native_stream` (prior
   52045755045), `native_standby` (52046874807), `legacy_dlq` (52048581643).
   These are prior controls, not combined evidence. Preserve native-/standby-
   flags and standby default checkpoint timing, and dlq- relay interception
   with legacy-dlq.tsv. None sets DIRECT_REPLICATE_V2. Never combine mode
   flags: global_restore selects native before poll before DLQ; the relay
   checks DLQ before poll. No import, reset, CHASM or reapply work required.
