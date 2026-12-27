# New replicated standalone run over a completed predecessor

Base `991fb9192`. Use `namespace-smoke.yml` with `global_restore=true`, `history_case=activity_failback_closed_run_conflict`. The branch-only reusable caller needs `actions: read` as well as `contents: read`; startup failure 52129016020 executed neither comparison.

[Baseline 52129133454](https://github.com/auenkr/temporal-rs/actions/runs/52129133454): Go job 161191596129 passed both directions. Rust job 161191595854 did not install the v2 winner: subsequent verification reported missing run `01a2b820-77d6-77cc-870b-524aa5e17e92`. The old resolver rejected non-running current state. Go `service/history/ndc/transaction_manager_new_workflow.go` takes create-as-current for a newer target over a closed current, not suppress-and-create.

Rust now passively creates the winner using `UpdateCurrent` with the completed predecessor's run ID and last-write version. The SQL transaction requires that same completed current row. No active termination or update of the old execution. The running-conflict path and ordering, source, initial snapshot and ownership guards remain in place.

[Verified pair 52131348530](https://github.com/auenkr/temporal-rs/actions/runs/52131348530) at `30cb3be4671bb842d0fef47dc9a6ae879d2f3695`: Go 161198718620 and mixed 161198718829 passed v1→2 and v2→11. On both cells explicit and omitted-run describe selected the new run. Releasing the held previous start and its completed outcome left winner pointer (including xmin), CHASM rows and record version unchanged. The old source's CHASM rows and record version matched its pre-promotion snapshot; both old outcomes matched the captured wire node and original result. Winner tokens completed; both prior runs remained readable after failback. Standalone history here means persisted CHASM state, not workflow event batches.

M2: take `4f975c956` (eval and case) and `30cb3be46` (Rust); omit branch-only caller commits `1f04bd184`, `dd0e6227a`. Covers successful eager completion, distinct failover versions and late start then outcome; not equal-version ties, terminal-before-start delivery, other terminal causes or local ID reuse.
