# Child dispatch with repaired History

The isolated `wip/m2-child-repair` head `b213cd61e6751038ceadf4d072c7bfd90aa4eb14` combines 25fcb5cb with 72747ad6 through 93455326 and records earlier evidence. It retains the cross-namespace default and the restrictions on versioned routing described in [History queues](history-queues.md). The additional probes touch only the harness and workflow. The later M6 evidence at 96e4bfd4 describes its own [global run](m6-history-repaired.md) on 25fcb5cb.

All focused runs used this same head on separate refs for workflow concurrency. Evals used one iteration. Namespace checks set global_restore and one selector each.

| Selector | Actions | Passed |
| --- | --- | --- |
| child_cross | 51918132068 | 8/8 |
| child_cross_disabled | 51918134917 | 8/8 |
| child_cron_handoff | 51918137661 | 8/8 |
| child_versioned | 51918140341 | 8/8 |
| build_handoff | 51918142974 | 2/2 |
| plain_close_gap | 51918129305 | 4/4 |
| reset_replay | 51918123211 | 2/2 |

Reset replay uses the same Rust reverse sender for both receivers. Pinned Go receives the unaltered duplicate. Only Rust receives the three negative probes. In job 160518722702 the relay cloned termination 1048722 before task 2097179 at exclusive watermark 2097180. It shortened the v1 boundary from event 6 to 5, then changed the base run UUID, then changed the termination reason, each on a fresh delivery of the original frame. Artifact 17900501327 records two persisted branch mismatches at 07:56:57.341 and 07:56:58.597 UTC, then an event mismatch at 07:57:00.598. No rejected stream advertised an inclusive or high-priority cursor past 2097179. The fourth, unmodified delivery allowed both subsequent terminations to reach the original owner with exact histories. This observes stream acknowledgments only. It does not measure durable checkpoint timing or Go rejection of altered duplicates.

Formatting 51917886772 left the tested head unchanged. CI 51918126040 passed with 352 comparison passes in job 160520189137 and all eight isolated Worker controls. The optional dedicated SDK matrix was skipped in this CI run.
