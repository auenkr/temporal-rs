# Worker matrix and History failback

- 5805c36a, CI 51766384655 job 160038379150 passed 16 service combinations × 22 scenarios. The application used the Go SDK. The eight Rust Worker combinations verified process replacement and task identities, including 43862 → 45734 with all Rust services. General Worker polling remained guarded.
- Focused run 51766406097 passed 9/10. Rust sender restart job 160033296755 (artifact 17843085168) rejected versions 11 and 12 and delivered task 1048612 on attempt 3. It failed before receiver restart because shard 1 lacked a persisted reader. A wire acknowledgement can precede the throttled shard write.
- a3d2ff8d includes dff52b15, which establishes the persisted reader before injecting the fault. Run 51771274189 passed all eight immediate and catchup cases. Restart job 160048963761 replayed 1048645 on attempts 3 and 4 with persisted cursor 1048576 and verified the reset branches.
- Rust/Rust job 160048964342 (artifact 17844921531) replayed task 1048596 with persisted cursor 1048576 and verified 3/3 events for e31fbc35-fdfc-467f-893c-b6bb1d824cfa. The latest reverse wire acknowledgement was 1048608. The subsequent forward reset failed while waiting for both branches with InvalidArgument, requested workflow history not found. Preserve this separately from the earlier missing-reader failure.
- These tests cover established readers. On cold sender startup without a queue or reader, Go catchupBeginWatermark and the Rust replication handler start at the shard end. An absent cursor provides no guarantee of recovering older unacknowledged tasks. Receiver-only restart retains the live sender cursor.

## Verified earlier-epoch duplicate handling

The reader-only a3d2ff8d passed CI 51771271070 (352/352) despite the focused reset failure. Keep focused restart tests alongside the matrix.

Combined bd19278b3db1b0f5c6fcd6a501898e1db14ce20f includes M2 686ea592. All 11 workflows passed on the first attempt. Focused 51776277803 passed 10/10. Jobs 160065067025 and 160065067065 rejected versions 11 and 12, replayed tasks 1048643 and 1048596 respectively on deliveries 3 and 4, and retained persisted cursor 1048576. Both replayed epoch 1 task 1048581 before reset 2097180, found both branches and matched 3 and 7 events exactly. Rust/Rust also rejected the changed earlier payload.

CI 51776259540 job 160068626700 passed 16 × 22 scenarios. All eight isolated Rust Worker replacements owned both batch tasks, including PID 53749 → 55763 with all Rust services. Unrestricted Worker startup was rejected. The application control still used the Go SDK.
