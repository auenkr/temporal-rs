# Return ownership during standalone heartbeat retry

Branch `wip/dec29-heartbeat-inflight` extends `34212db30`. The previous
reverse fixture closed attempt two before failback. Here the promoted
History polls attempt two and replicates pickup at version 2, count 5
before returning the namespace to the original cell at version 11.

[Actions 52449345614](https://github.com/auenkr/temporal-rs/actions/runs/52449345614)
passed all four disposable cases on `0a0754b25175e1ac5125ded57f80a049b5aac05c`.
Three conditional bootstrap jobs were skipped. Directions below follow
ownership at failback. Go peers use the existing pinned fixture.

| Outgoing History | Returning History | Job |
| --- | --- | --- |
| Go | Go | 162251341878 |
| Go | Rust | 162251341678 |
| Rust | Go | 162251341443 |
| Rust | Rust | 162251341828 |

Every outgoing cell rejected a different result with FailedPrecondition
and NamespaceNotActiveFailure naming the correct namespace and clusters.
After 12 seconds of polling on the returning cell, both databases still
matched their own pre-return snapshots. The same started attempt retained
checkpoint two and its start time. The returning cell accepted the original
stamp-two token before the unchanged 55-second heartbeat deadline.
LastAttempt, LastHeartbeat and Outcome matched across cells at closure
with Outcome at version 11, count 6. Exact typed NotFound replay rejection
and another 12 seconds of polling left both databases unchanged.

No duplicate token appeared in either window. These observations cover
successful completion of a replicated live retry. They do not establish
behavior for expiry during failback or a missing pickup snapshot.
No production change was needed.
