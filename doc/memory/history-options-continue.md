# Updated workflow priority across continue-as-new

M2 base `wip/m2-id-reuse` at `aff08d2d3`. Existing options probes read the same execution after restart; chain probes did not update options through History before continuing. `history_options_continue` combines both. Only History changes; Frontend, Matching and Worker stay on pinned Go `6f1263af4e13f70502187053004d4680d582e043`.

The first owner sets priority 2 with fairness key `chain` and weight 1, masks just `priority.priority_key` to 3 and repeats the update. A raw workflow-task completion issues continue-as-new on the same queue without supplying priority. The replacement owner checks both runs, replays 3 as a no-op, changes to 4, repeats 4 and continues again. The final owner reads all three runs. Each check compares database mutable state, Describe, start priority, exact update sequence and identity, and first/previous/next run links. Full priority comparisons include the preserved fairness fields. All six update responses per chain check the presence or absence of update time.

## Actions evidence, 2026-12-27

Run `52114851903`, job `161145976258`, passed at `685fb18eed4d2eeba1b1dfbcdd31903a77f04b11`. Separate PostgreSQL databases, verified executable and PID changes:

- Go → Go → Go: 22049 → 22164 → 22216.
- Go → Rust → Go: 22355 → 22475 → 22531.
- Rust → Go → Rust: 22693 → 22804 → 22858.

All ten normalized readback lines per chain matched. Run A started without priority and recorded updates `[2,3]`; B inherited 3 and recorded only `[4]`; C inherited 4 and recorded no updates. No Rust mismatch was observed. Artifact `17979205694` (`history-options-client-retries`, three days), SHA-256 `e3f049bb2e34bfd9495987fc0848c8f5acbb95093bd33576996ea3bd4b4865f3`.

## M2 handoff

Take the eval, runner selection and `history-options.yml` changes together. The isolated branch runs only the three chains. On integration branches the chain loop follows normal, fault and receiver-change modes in the same build; retain any newer branch filters. This evidence covers same-queue priority and fairness, not deployment overrides, cross-queue routing, retries or cron. No production patch required.
