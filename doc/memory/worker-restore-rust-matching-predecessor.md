# Rust Matching predecessor with acknowledged V1 restore rows

Manual worker-restore-live.yml path `rust-matching-replace` extends ce29c18a8 and keeps `matching-replace` for Go predecessors. [Actions 52662243604](https://github.com/auenkr/temporal-rs/actions/runs/52662243604/job/162973170366) passed at d5bd9413d with pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18206545466](https://github.com/auenkr/temporal-rs/actions/runs/52662243604/artifacts/18206545466) names directories by Matching successor.

Both arms used the existing Rust Matching launcher on active and the same Go-to-Rust Worker takeover during standby lag. The fixture verified binaries by PID, required acknowledged physical rows before killing Matching, and compared each sampled persisted acknowledgement with the prior sample for that V1 partition. Neither arm regressed. All seven original IDs were covered at replacement and affected range IDs advanced from 1 to 2.

* Rust PID 20470 to Go PID 23769 retained partition 1 tasks 2 and 3 at ack 3. Final partition 1 ack was 100009.
* Rust PID 25280 to Rust PID 28476 retained root task 2 at ack 2 and partition 1 tasks 2 and 3 at ack 3. Final root and partition 1 acks were 100007 and 100005.

These rows survived the offline check, successor polls and enqueue. Twelve bounded public polls before and twelve after each swap returned no stale tasks. Each successor completed 32 distinct fresh tasks and the final poll returned no extra delivery. All original rows were gone at the first sample after consumption and remained absent through 75 seconds. Tracked partitions reported zero final backlog. Both stores retained the original three completed current executions with next event ID 6.

This matches the observed Go predecessor behavior in run 52658777720. The scope is a single active Matching owner, V1 subqueue zero and bounded observations. No fair queues, simultaneous owners, forced cleanup, runtime changes or stock activation.
