
## Deterministic termination before pickup

[Actions 52462162813](https://github.com/auenkr/temporal-rs/actions/runs/52462162813/job/162293404215)
passed on `f7203d37c2e36a87b6d5165af76e20ed8279aea5` from `c8e1f8d55`,
artifact 18121570131. The single paired job used two iterations on
pinned Go and two with only History replaced by Rust. The temporary
push caller was removed. The reusable fixture requires explicit
`child_before_pickup: true` with scenario `history_peer_sidecars`.

Each parent assigned a unique queue without a child poller and returned
the child run ID after learning that the execution had started. Parent
events 5 and 6 recorded initiation and child execution start. The fixture
checked the child ID, run, policy and queue against the parent history
and the parent ID, run, namespace and initiation link on the child.
All four persisted child histories contained exactly these events.

1. WorkflowExecutionStarted
2. WorkflowTaskScheduled on the isolated queue
3. WorkflowExecutionTerminated by parent close policy

Polling began only after event 3. Each five-second poll delivered no task.
The post-window history read still ended at 3 and the peer checker found
zero child completion replies per run. The Go runs were
`01a2c078-c5e5-70d4-9d7a-4db314fc6934` and `01a2c078-d997-7d71-8832-a3e7959a183d`.
The Rust runs were `bd4789ca-552d-4a94-ad7a-a46581203889` and
`8a840d1e-db2e-46f9-90d1-a7b7ba0c130d`.

This control establishes the before-pickup ordering with bounded
post-close polling. It cannot estimate natural race frequency or exclude
delivery beyond that window. No broad inventory ran, and the original
strict totals and unmatched rows are unchanged.
