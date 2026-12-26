# Child partition writes across Matching replacements

Use the optional Evals scenario `build_child` with auto services on `wip/m4-child-backlog`. The branch starts at `673935f7` and keeps `build_forward` as a separate root-write control. The Go pin is `6f1263af4e13f70502187053004d4680d582e043`. The isolated PostgreSQL fixture sets two read and two write partitions and a one-second Matching ack update interval. Only Matching changes implementation.

Each replacement uses a fresh queue and a committed version-2 assignment rule. History picks the write partition. Start four workflows without pollers and continue up to 32 if either partition is absent. An all-root or all-child sample fails. Inspect `tasks` and `tasks_v2` for the entire unique queue and require exactly one allocated task per expected workflow and run. Check the full binary key (namespace UUID, encoded winning build, partition suffix `#0` or `#1`, workflow queue type) and the SQL and protobuf task IDs. Require the same ordered keys, task IDs and protobuf bytes after replacement. Compare the complete root and child versioned user data on each owner.

Poll only `/_sys/<queue>/1` through Matching. Accept either order, require first attempts and unique workflow/run IDs, complete each task through Frontend and wait for its SDK result. For both physical keys decode `TaskQueueInfo` from `task_queues` after confirming every stored task belongs to the priority store. Require zero approximate backlog and a durable ack at or above the largest observed task ID. This allows asynchronous garbage collection and range gaps after replacement. The test covers sequential owners on one Matching endpoint. It does not exercise simultaneous hosts or require equal random partition counts across independent runs.

The first run `51919605312` on `1df1772b` observed three root tasks and one child task in the Go control. Delivery completed but the fixture could not decode a single metadata row from a union of both stores. Go `service/matching/db.go` initializes `otherHasTasks` for migration on queues that support fairness. Metadata may exist in both stores. The corrected query rejects any task in `tasks_v2` and checks the owning priority lease only. This scenario does not test fairness migration.

## Actions results on December 26, 2026

Run `51920846539`, job `160527474988`, passed three iterations per side at `6c1f308b`. Each candidate iteration starts Rust Matching and replaces it with Rust, Go and Rust in sequence. The baseline uses Go throughout.

| Matching transition | Replacements | Root writes | Child 1 writes | Completed |
| --- | ---: | ---: | ---: | ---: |
| Go → Go | 9 | 22 | 15 | 37 |
| Rust → Rust | 3 | 8 | 4 | 12 |
| Rust → Go | 3 | 8 | 4 | 12 |
| Go → Rust | 3 | 5 | 7 | 12 |

All 73 stored tasks survived replacement byte-for-byte and completed on first delivery. All 36 physical queue checks reached the observed high task ID or beyond with zero backlog. No discrepancy was observed for these sequential priority-queue handoffs.
