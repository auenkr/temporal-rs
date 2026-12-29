# Rate-only and reassigned deployment queues

From ecea9066f, pick 44985507e for the eval and 091584c76 for the workflow assertions, preserving the destination branch selector. Actions 52289873580 job 161710511228 artifact 18047313717 passed at 091584c7668d528771d58e5d604703692dbd4e14. No runtime mismatch or production change.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 queue helpers and Rust IsVersionMissingTaskQueues used the same disposable Matching service and synthetic version histories. A bounded query on an unpolled queue generated add rate without durable work. Matching statistics were checked before and after each rate comparison.

| Missing workflow queue | Current version | Old backlog | Add rate | Go and Rust |
|---|---|---:|---:|---|
| rate-queue, Worker 39623 | probe.rate | 0 | 0.500489 | true |
| rate-queue, Worker 39794 after decay | probe.rate | 0 | 0 | false |
| probe-queue, before reassignment | probe.build | 1 | 0 | true |
| probe-queue, after reassignment | other.new | 1 | 0 | false |

The same previous and candidate pair was checked before and after changing ownership. The old version still had backlog, so the negative decision cannot be explained by draining it. The measured positive rate is not a threshold. The run required thirteen read completions and four startup controls; seventeen excluded histories remained pending with no workflow or activity pollers. No live deployment or default starts. The rate and reassignment checks cover workflow queues, not every queue type or a concurrent routing race.
