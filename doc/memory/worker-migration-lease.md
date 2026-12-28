# Migration queues and Worker heartbeat compatibility

Base 0351d367e. Runtime pick 9f6e5bfed93233ce9f95af7902c1136b69f28c74
contains four files. It combines the runtime changes from 87f105f14 with
the exhaustive ShutdownWorkerRequest cleanup from 643478831 on be50a4bb2.
It omits unrelated History and evaluation changes from those branches.
The consolidated branch at 2b7f5981e already includes this pick via
94163c358. Its workflow runtime files match the pick and source inspection
confirmed the migration feature and environment guards, namespace opt-in
and full queue group survived integration. Do not apply the runtime twice.

Migration contributes both dedicated queues before Global builds its
HeartbeatGroup from the full queue list. Keep distinct poll instance keys
and a single grouping key. Namespace components opt in independently.
Both paths respect namespace capabilities. The shared activity runtime's
awaited WaitCatchup heartbeat is separate from the periodic Worker lease.
ShutdownWorker forwards the final snapshot to Matching. An extra lease
renewal during shutdown would move the History expiry deadline.

## Isolated verification

[Actions 52352225936, job 161922536803](https://github.com/auenkr/temporal-rs/actions/runs/52352225936/job/161922536803)
passed on 763f8bdbe1b250b7b6675a2ea60062f4fb07f587 against pinned Go
6f1263af4e13f70502187053004d4680d582e043.
[Artifact 18074638167](https://github.com/auenkr/temporal-rs/actions/runs/52352225936/artifacts/18074638167)
contains the executor log and 80 histories, including both directions of
crash recovery. The follow-up retains the runner's Go formatting.

Rust PID 33037 reported default, DLQ, parent-close, classic migration and
sharded migration queues under ad585048-3246-40f6-b0ab-4116802c07db.
All five instance keys differed and stayed stable over a 60-second renewal
within five seconds of tolerance. SQL found one active group for this key.
After SIGTERM all five DescribeWorker results reported ShuttingDown with
the same instance, group, identity, queue and start time. No synthetic
Worker heartbeat was sent.

This fixture uses a 120-second minimum timeout to observe successive beats.
It does not establish lease expiry or recheck standalone namespace renewal.
See system-worker-automatic-heartbeats.md and system-worker-global-heartbeats.md
on their respective source branches for those controls. The consolidated
branch has its own CI owner. This run covers the isolated migration runtime
with Go peers and controlled loopback progress. No live replication, default
activation or handover was exercised.
