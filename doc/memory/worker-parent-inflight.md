# In-flight parent-close activity recovery

[Actions 52543647719](https://github.com/auenkr/temporal-rs/actions/runs/52543647719/job/162567609370)
passed on `7480f1ad8` atop [two-host placement](worker-parent-hosts.md)
`584b68d6d`. [Artifact 18153404684](https://github.com/auenkr/temporal-rs/actions/runs/52543647719/artifacts/18153404684)
contains both process logs, the persisted attempt-one ActivityInfo, public
protobuf histories and normalized traces. The final manual workflow uses
`inflight=true` for this case and defaults to graceful turnover.

Go `6f1263af4e13f70502187053004d4680d582e043` supplied Frontend, History
and Matching for both disposable PostgreSQL arms. Go Workers used
temporal-system. Rust Workers used evals-processor-fa29e2c1-13ea-4312-bd84-cb3d21618866
with the existing scoped per-host opt-in. No activation or manager change.

| Worker | Processor run | A PID | B PID |
|---|---|---|---|
| Go | 2266c4bb-76c3-4ff3-9fec-6d20fe7db7c8 | 29125 | 29280 |
| Rust | 0b87d123-a476-45d4-9014-847b44f30985 | 32636 | 32769 |

The fixture signals one legacy batch with no parent and three standalone
termination targets. A row lock on the second execution holds its write.
Before SIGKILL, PostgreSQL showed a blocked backend and next event IDs
4, 3, 3 for the three targets. Describe reported STARTED and the persisted
activity row confirmed attempt one, start time, matching activity ID and
owner temporal-system@127.0.0.1:7239. The fixture waited for A to exit
before releasing the lock and launching B.

Both arms took about 310 seconds from interruption to completion, consistent
with the unmodified five-minute StartToClose and ten-second retry interval.
The same run retained schedule event 6. Activity start event 7 named
temporal-system@127.0.0.1:7249, attempt two and prior StartToClose timeout.
B completed the activity and final workflow task. Each processor ended
at event 12. All six targets had exactly one termination by the processor
with reason “by parent close policy”. SQL next-event pointers agreed with
public history lengths and no activity rows remained.

The second termination event carried a first-attempt timestamp in both arms.
Event time does not establish commit time. The interrupted RPC could finish
after A exited. The third termination occurred after B started attempt two.
This proves one durable effect per target under retry, without asserting
one RPC per target. It excludes real parent linkage, automatic Rust system
polling, mixed-language Worker pairs and Rust History timeout processing.
