# SQL reconciliation after graceful SDK handoffs

[Run 52462897645, job 162295819595](https://github.com/auenkr/temporal-rs/actions/runs/52462897645/job/162295819595)
passed on e3f2241635f8d67ee8b35759fa6e7ce1780db0cd.
[Artifact 18120681497](https://github.com/auenkr/temporal-rs/actions/runs/52462897645/artifacts/18120681497)
has SHA-256 6515a22b3541ffdfb895ee5185c725c74b26b6a91a7a0ce87bed59a4b64acfa7.
The artifact retains the SDK evidence, summary.txt and five sql-ARM.txt
reports for seven days. No database dump is required for reading the reports.

Use f7704a59e and 96402bca4 once each, then 4ff4f67e3 and this note.
2515d6d92 is the local equivalent of 96402bca4. Exclude the isolated
trigger and its removal. The final workflow is manual only. Preserve
independent crash options if combining workflow changes.

The [graceful runner](temporal-sdk-live.md) exercised Go → Rust while
canary-01 waited and Rust → Go while canary-02 waited. It ran canary-03
after rollback. Each of the other three peers kept its identity during
each replacement. Open query state, visibility, run IDs and history
prefixes survived all eight changes. The separate all-Go arm supplied
the baseline. Every arm used its own fresh canary_ARM and
canary_visibility_ARM databases on disposable Actions PostgreSQL.

| Arm | Namespace UUID prefix | Go → Rust → Go PIDs | Executions | Current | Histories | Visibility | SQL rejections |
|---|---|---|---:|---:|---:|---:|---:|
| gggg | 66166bcf | baseline | 9 | 6 | 9 | 9 | 15 |
| frontend | 06098aa0 | 22509 → 22660 → 22722 | 9 | 6 | 9 | 9 | 15 |
| history | dd446dc9 | 22879 → 23032 → 23155 | 9 | 6 | 9 | 9 | 15 |
| matching | 8e0162bd | 23365 → 23563 → 23660 | 9 | 6 | 9 | 9 | 15 |
| worker | 077627e3 | 23851 → 24010 → 24045 | 9 | 6 | 9 | 9 | 15 |

After all launchers exited, the [read-only checker](sdk-canary-sql.md)
reconciled the complete ledger in each pair, including both handoff
rounds. Across five arms it matched 45 distinct closed runs and their
event histories, 30 current pointers and 45 visibility rows. The 15
continued-as-new predecessors remain in execution history while their
successors are current. All 75 in-memory SQL rejection controls passed
in addition to the 82 SDK and process controls.

SQL snapshots cover the final state after shutdown. Evidence during
the handoffs comes from the SDK and process checks. This run did not
test crashes, in-flight activity migration, the static matrix or
uninterrupted availability.
