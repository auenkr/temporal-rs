# Shared batch coordinator and isolated cancellation child

[Focused Actions run 52930040683](https://github.com/auenkr/temporal-rs/actions/runs/52930040683) passed on 17d48c2a81125377506d4bad6e82e19b0fa7573c from c078e882c. Select only `child_batch=true` in worker-query-ledger.yml. The test checks the running Frontend executable before each group. Both groups use Go History and Matching, disposable PostgreSQL and Go SDK pollers.

Keeping the standard batch type, namespace division and per-namespace queue on the parent lets both unmodified Frontends manage it. StartBatchOperation supplies two explicit workflow and run pairs. The coordinator starts one child on eval-batch-child-v1 with a GetVersion marker and terminate-on-parent-close policy. The child pauses before its second request. On completion an activity matches target cancellation origins to the child run and initiated event IDs before the parent publishes stats in its memo.

| Observed with both live Frontends | Final Describe | Parent and child | Target cancellation requests |
| --- | --- | --- | --- |
| Release second request | Completed 2/2 | Completed | 2 |
| Stop after first acknowledgment | Failed 0/0 | Terminated | 1 |
| Stop after child starts without a poller | Failed 0/0 | Terminated | 0 |

All six child runs reached terminal status. Stop preserved the first request already recorded. Each Describe returned the cancellation type, two executions and zero failures. Running Describe showed 0/0 even after the first acknowledgment. The parent has no pending batch activity heartbeat, so public progress and stopped counts omit partial work.

The fixture stops the stock system Worker before installing the coordinator. This leaves mixed pollers and replay of the parent's new start-child command unresolved (see worker-batch-version-boundary.md). The child marker alone cannot protect parent replay. The probe covers explicit targets and two controlled stop points. It does not establish cancellation rollback, in-flight transfer behavior, query recovery or a fix for the production undercount. Production defaults and strict gates remain unchanged.
