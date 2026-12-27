# RawHistory error-path audit (source only)

Reviewed `3f0f05b1` against Go gitlink `6f1263af`. No new run or runtime change. The earlier formatter evidence is in `history-raw-format.md`.

Both direct V1 (`engine/replication/raw_history.rs`, `select_branch`) and V2 (`engine/replication/backfill.rs`, `get_workflow_execution_raw_history_v2`) use `temporal-persistence/src/version_history.rs::find_first_index_with_item` for missing start/end items. V2's exclusive-end retry uses the same helper with the previous ID. This is the only version-history lookup in these paths where Go formats whole protobuf messages. It uses `item_text` and `histories_text`, not Rust Debug. Index-out-of-range, empty history and missing common ancestor use matching literal errors. No second formatter is needed.

## Remaining source differences to verify separately

- **Malformed wire token, both APIs:** Go `service/history/api/token.go::DeserializeRawHistoryToken` propagates the protobuf unmarshal error. Rust maps decode failure to `InvalidArgument: Invalid pagination token.` Compare the direct gRPC status and message for truncated wire bytes separately from a decodable token missing histories. Do not assume the final Go status from the helper alone.
- **V2 validation order:** Go normalizes bounds from the saved histories before checking cursor identity. Rust checks identity first and rejects `start >= end` before comparing saved bounds. Pair a changed run with an absent version, then test equal/reversed bounds on a known branch. Compare error precedence and absence of data. Keep identity and branch ownership checks intact.
- **V2 branch lifecycle:** Rust loads the persisted execution even on resume and requires an exact recorded branch token. Go selects from the cursor and may refresh same-branch metadata after reading (`RefreshBranchTokenAfterRead`). Existing index switches retain both exact tokens. Probe metadata-only replacement and deleted execution separately under explicit validation/replacement settings; do not weaken ownership checks based on source inspection.
- **Direct vs Admin V2:** Go validates workflow/run/page size in `service/frontend/admin_handler.go`, not equivalently in direct History V2. Rust direct History has a combined `invalid raw history request` guard. Compare these surfaces independently before changing messages.

These are follow-up probes, not newly observed wire failures. The prior escaped-byte comparison covers known protobuf fields, not unknown protobuf field preservation across decoding.
