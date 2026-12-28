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

## Clock boundaries and Rust-origin follow-up

`wip/m5-clock-boundaries` follows `560f2d623`. Use `namespace-smoke.yml` with `global_restore=true`. `activity_failback_clock_go` is the pinned Go control and `activity_failback_clock_rust` changes the receiver. `activity_failback_clock_origin` changes only the History source for the original natural reuse test. These selectors have independent concurrency groups. Before they were isolated, `52202078339` was canceled in checkout. It produced no comparison.

The boundary probes are synthetic stream tests in disposable clusters. Both starts and the first completion are real. For equal and older, change only the second initial frame's last-running clock to the prior completed clock or one less. Require that exact clock in the receiver database after acknowledgement. The Go sender emits an initial mutation with base count zero. An early snapshot-only probe in `52202204199` caused a reconnect and unmodified verification repair. Exclude its equal and older jobs even though they were green. The corrected fixture handles both forms and checks the stored value. For running, replay the original start in the completion slot. Require unchanged first-run nodes and record version before releasing the next start. This simulates a missing close and does not test subsequent close repair.

Pinned Go observations at namespace version 2 follow.

- `52203330150` on `13c40b04d`, equal job `161429962747` stored 1048580 against 1048580. Older job `161429963086` stored 1048617 against 1048618. Both kept the completed incumbent current and byte-identical at record 3. The other run was Zombie with Running status at record 2.
- `52202204199` on `28d10b2ec`, running job `161426372723` observed the first start at 1048576 and successor at 1048588. The successor became current and Running at record 2. The predecessor became Zombie with Running status at record 3. The final receiver fixture asserts the observed pointer, both execution states, statuses and record versions and compares predecessor node bytes separately from its changed record version.

Rust-origin `52202119950` reached the second start and failed with Unimplemented for standalone activity ID conflict policy. `3f841592c` permits explicit AllowDuplicate after successful completion while holding the pointer lease and comparing the previous run ID and last-write version. Same-request replay still returns the existing run. `52202993567` job `161428896311` passed at this commit, using natural clocks 1048587, 1048589, 1048591 and 1048593. Go acknowledged both start snapshots and completion mutations. Both cells checked current and explicit reads, wire results and unchanged predecessor rows. The matching natural Go-source control was already green in `52200859388`.

`52204030090` at `78f4b9caa` was a mixed result. Equal job `161432254115` passed at 1048580 and older job `161432253700` passed at 1048590. Both verified the Go decisions and retained prior rows. Running job `161432254056` failed before acknowledging the successor. The first receiver error in `active-history-rust.log` was `a write requiring the CHASM runtime`. Later verify retries reported a missing run because the replacement transaction had never committed. The passive state-only transition needs to validate the standalone tree without writing it. `1b1f84f0d` limits that path to a clean passive Running to Zombie transition with Running status and standalone activity archetype, leaving the normal CHASM guard for other writes. The dedicated `activity_failback_clock_running` selector exercises only that Rust receiver case. The full Go and Rust boundary selectors now each include all three checks.

The isolated running receiver passed `52204943434` job `161435169732` at `1b1f84f0d`, including byte-identical previous CHASM nodes, old record 2 to 3, Zombie/Running, and a new current Running/Running record 2. Integrate the branch delta above `560f2d623` together. The runtime changes are `3f841592c`, `78f4b9caa`, `1b1f84f0d` in that order. The last two commits depend on each other for running displacement.

Evidence is per job and commit. No combined rerun or full CI was performed. This covers positive clocks at the same active namespace version for initial eager starts. Equal or older incoming clocks against a still-running predecessor remain unsupported. A late completion after passive displacement, noninitial updates to a losing run, and Rust-origin reuse after failure, cancellation or termination are outside these checks. The synthetic stream cases do not establish that a healthy source naturally emits such clocks.
