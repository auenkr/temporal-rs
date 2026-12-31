# Cold child routing after Matching takeover and redirect replacement

[Focused Evals 52950190309](https://github.com/auenkr/temporal-rs/actions/runs/52950190309) passed at de9362ac0fe74d90935d095ca69ab36b9a0f4391 against Go 6f1263af4e13f70502187053004d4680d582e043. Select build_forward, auto services and one iteration.

The [live redirect test](matching-redirect-replacement.md) now uses three read partitions and one write partition. Partition 1 follows live edits. After takeover, a second workflow is queued under the winning source build before the new owner replaces bridge → canary with bridge → terminal. The fixture checks that workflow's root row again after the edit and snapshots PostgreSQL user data and the reverse index.

[Run 52947527402](https://github.com/auenkr/temporal-rs/actions/runs/52947527402) found partition 2 already loaded on pinned Go before any explicit worker poll there. All six passing arms also reported previously_loaded=true. ForceUnloadTaskQueuePartition evicts it, then DescribeTaskQueuePartition with OnlyIfLoaded must return FailedPrecondition and “partition was not loaded”. Avoid reading child user data before polling because that can initialize the partition.

The first direct poll on partition 2 delivered the expected workflow and run to terminal on attempt one in all three Go controls and Rust → Rust, Rust → Go and Go → Rust. Completion succeeded. The SQL snapshot remained unchanged and the loaded child's entire user-data protobuf matched the decoded version 6 row. Partition 1 still checked deletion at version 7 and delivery to bridge.

This verifies cold reinitialization after explicit eviction on a single host per owner. It does not establish why the partition was initially loaded or cover separate root and child hosts. No Matching runtime divergence surfaced.
