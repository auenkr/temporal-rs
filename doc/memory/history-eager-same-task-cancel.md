# Canceling eager workflow activities in the scheduling task

Actions `52173761437`, job `161334748377`, artifact `18001892580`, passed at `4003e479900be787789ed6405553bf7da60bbe12` on `ff79cb84c`. PostgreSQL, pinned Go `6f1263af4` then only Rust History with Go peers. No production divergence. Go looks up each candidate after all commands; Rust `engine/eager.rs` retains only still-pending candidates before grants.

Both owners processed the schedule and cancellation of schedule ID 5 in workflow task completion 4. The canceled event linked the exact cancellation request, started ID zero, identity `eager-worker` and JSON `ACTIVITY_ID_NOT_STARTED`. Both scheduled a follow-up workflow task and completed the workflow.

- Canceled alone: zero inline deliveries, empty `activity_info_maps`, 11 history events.
- Two eager schedules then cancel the first: only schedule 6 persisted and only its attempt-one token and input returned. Completing it removed the last activity row. The 14-event history linked its single start and completion to 6, not 5.

For each case, both Matching task tables were empty for the isolated activity queue before and after a three-second raw Frontend poll, which returned Canceled with no response only at local cancellation. This bounds the delivery observation; it does not claim no transient RPCs or indefinite non-delivery. Default eager policy, not partial grants, IsActivityTaskValid, standalone activities or owner changes. The separate `history_eager_cancel` scenario does not modify M1's PEERS inventory.
