# Standalone activity reuse at the same failover version

## Reconciliation

`7c48d2610` on `t3/m2-cold-displaced-repair` contains the running conflict check `0e5f9435d` and notes `991fb9192` by ancestry. Run `52126593658` passed at `0e5f9435d`. Do not replay these commits on that base. This ancestry check does not establish inclusion in every M2 candidate.

The completed predecessor comparison passed separately in `52131348530` at `30cb3be46` on `wip/history-standalone-closed-conflict`. Its selector `activity_failback_closed_run_conflict` and receiver changes were absent from the cold repair base. `wip/m5-standalone-clock-selective` reconciles these paths without the old branch-specific caller. Apply in order above `7c48d2610` or equivalent content.

1. `244236362` adapts the completed predecessor compare-and-set to the repair resolver's optional gap return. Skip if already present by content.
2. `eb52663e5` combines the previous-result and unchanged-row checks with the existing displaced heartbeat, repair and cold replay checks in `activity_standalone_run_conflict.go` and the namespace workflow.
3. `384d96175` adds `activity_failback_run_clock` to `namespace-smoke.yml`, dispatches from `activity_failback.go` and implements the sequential comparison in `activity_standalone_run_conflict.go`.
4. `973a8f010` handles a strictly newer same-version clock over a completed replica. Preserve the existing source checks, current-pointer lease, initial full snapshot requirement, namespace version check and previous run ID plus last-write version compare-and-set.

## Paired evidence

Use `global_restore=true` and `history_case=activity_failback_run_clock` in disposable Actions clusters. The promoted Go owner uses two eager starts with distinct request IDs and one business ID. Both cells must observe the first completion before reuse. The relay observes original version 2 frames. Each transition requires acknowledgement, the same persisted last-running clock on both cells, current pointer and explicit and omitted-run reads. Each completion must match the run-specific result and wire Outcome. The first run's CHASM rows and record version must remain unchanged during the second run.

Baseline `52199410577` passed Go job `161417498892`. Rust job `161417498508` rejected the second start as `ambiguous activity run precedence` and stopped advancing its acknowledgement. The completed clock was 1048591 and the next start was 1048599. Pinned Go `6f1263af4e13f70502187053004d4680d582e043` compares the last-running clock when versions match in `service/history/ndc/workflow.go`.

Run `52200859388` passed at `973a8f01026921a6adb78c9444a549d77f4aa5b9`. Go job `161422074632` (artifact `18012846466`) advanced from completion 1048607 to start 1048615. Rust receiver job `161422075053` (artifact `18011363855`) advanced from completion 1048591 to start 1048599. Both verified the second completion and unchanged predecessor. The workflow checked formatting of both Go fixtures.

This verifies a tie in version with a strictly increasing clock. Equal clocks, decreasing clocks, running same-version predecessors and Rust-origin reuse remain outside this comparison. The previous distinct-version selectors were not dispatched again. Their cited evidence is from the original branches.
