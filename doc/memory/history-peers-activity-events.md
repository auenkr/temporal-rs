# Persisted activity IDs for the four unmatched Matching keys

Focused `history_eager_peers` run `52189622980` passed on `c1fd25c4b3e7a8b7ac2dc6a50c6e86909cfeecff`, branch `wip/m6-eager-events`. The delta from `04467fbd5` is evaluation-only. It reuses the focused overlay from `4a45b7858` and `552fe6837`. Go pin `6f1263af4e13f70502187053004d4680d582e043`, PostgreSQL, one iteration, Go peers and only History swapped. Artifact `18007933283` SHA256 `f2c2bc0347b20a3f8af60a8176563a911268cdef1fc0c65bd7b9bed0643d4281` includes `history-peers/activity-events.json`, per-owner `calls.jsonl` and per-scenario listener proofs.

Each side requested six eager executions. Go returned six inline tasks and had zero Matching starts. Rust returned none inline and recorded six Matching starts. All twelve activity identities had exactly one observed delivery and one successful completion on attempt one. No duplicate persisted schedule, start or completion appeared. Both sides had the following event IDs.

| Scenario | Runs per side | Scheduled | Started | Completed | Next event | DB version Go / Rust |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| workflow_activity | 1 | 5 | 6 | 7 | 12 | 7 / 8 |
| child_workflow (child) | 1 | 5 | 6 | 7 | 12 | 8 / 9 |
| cancellation (cleanup) | 1 | 11 | 12 | 13 | 18 | 10 / 11 |
| visibility_list | 3 | 5 | 6 | 7 | 12 | 7 / 8 |

`evals/scripts/history-eager.py` joins the command, inline return or Matching start and completion token by scenario, run, activity, scheduled event and attempt where available. `evals/scripts/testdata/eager_history.go` reads each run in a read-only repeatable-read transaction after service shutdown. It decodes every ordered PostgreSQL history node, verifies contiguous IDs and a single tree entry, checks the start's schedule reference and both completion references, and rejects additional activity outcomes. The closed workflow must end canceled for cleanup and completed otherwise. The execution cursor must follow the last event and no activity info row may remain.

Rust's record version was one higher throughout. That is consistent with a separate Matching start update. Versions alone do not identify which write advanced the counter. The proof compares event identity and multiplicity, without requiring equal physical versions. This is fresh evidence on the same runtime, not a reconstruction of the original `52186338476` histories. Strict `52189118720` remains 70/2/7 with eight unmatched rows. Keep this focused route assertion isolated from revisions implementing Rust inline dispatch, where the expected route changes.
