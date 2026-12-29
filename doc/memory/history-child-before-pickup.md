# Deterministic termination before pickup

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

## Rust Matching with both History implementations

[Actions 52464559937](https://github.com/auenkr/temporal-rs/actions/runs/52464559937/job/162301298693)
passed at `fecb6b0df97121aa0d379665f47d6851dea7847b` on
`wip/dec29-child-matching-pickup`, artifact 18121916412. The focused
fixture sets both `child_before_pickup` and `child_matching_pair` on
`history_peer_sidecars`. The temporary caller was removed afterward.
Each combination used separate databases and trace directories, with
Go Frontend and Worker. The probe verified executable paths, service
arguments, PIDs and socket ownership on History 7234 and Matching 7235
before and after each pair of iterations.

| History | Matching | Passed | Actions run |
| --- | --- | --- | --- |
| Go | Go | 2/2 | 52464559937 |
| Go | Rust | 2/2 | 52464559937 |
| Rust | Rust | 2/2 | 52464559937 |
| Rust | Go | 2/2 | 52462162813 (prior evidence) |

The six fresh executions linked parent initiation 5 and child start 6
to the expected workflow, queue and run. All six histories ended at
parent-policy termination 3 after schedule 2. The checker found zero
child completion replies and no worker received a task during any
five-second post-close poll. Rust Matching examples were Go History run
`01a2c089-2d0c-72b3-b0d3-65dd0047dc5a` and Rust History run
`ed5d172c-5d01-4425-93e4-03f225d3e716`.

The Go client overlay observes Frontend completion calls. It does not
instrument Rust Matching internals. The delivery evidence comes from
worker polls and persisted histories. These bounded checks leave the
strict inventory and unmatched rows unchanged.

## Live Matching replacement between termination and polling

[Actions 52467182970](https://github.com/auenkr/temporal-rs/actions/runs/52467182970/job/162309920176)
passed at `32ae06913b7e078dd5d40a93470d407821477046` on
`wip/dec29-child-matching-replacement`, artifact 18122063751.
The prior static controls kept Matching unchanged. This isolated run
enabled `child_matching_swap` alongside both flags above and used one
fresh database pair for each direction. The temporary caller was removed.

| History | Matching replacement | Old PID | New PID |
| --- | --- | ---: | ---: |
| Go | Go to Rust | 34864 | 35030 |
| Rust | Go to Rust | 35254 | 35449 |
| Go | Rust to Go | 35632 | 35823 |
| Rust | Rust to Go | 35997 | 36195 |

For every run the parent linked initiation 5 and start 6 to the expected
child. The harness observed child termination 3 before stopping Matching
gracefully, then started the opposite implementation against the same
store. The before and replacement proofs bind executables, arguments,
PIDs and listener sockets. Matching changed PID and socket inode on 7235.
History retained its listener and all other process identities stayed
fixed. The replacement proof was checked again after polling.

Each queue was quiet for five seconds. A fresh workflow on that same
queue then delivered a token for the expected new run at start event 3.
The probe was terminated and each original child still had exactly three
events and zero completion replies. This covers graceful replacement
and bounded worker delivery. It does not prove that a stale queue row
was present at shutdown, simulate a crash or exclude later delivery.
The strict inventory and original unmatched rows remain unchanged.

## Abrupt Matching death with a pending child task

[Actions 52470579704](https://github.com/auenkr/temporal-rs/actions/runs/52470579704/job/162321003352)
passed all four cases at `98dd5b6178d48221b512aedeb65dd37f8797733a`
on `wip/dec29-child-matching-crash`. Artifact 18124662988 contains
the service proofs and child histories. The job log retains the full
before-kill and after-reap digests. The temporary caller was removed.

Enable `child_matching_crash` alongside the live swap inputs. The parent
waits for a signal while the runner reads both PostgreSQL task stores
in a read-only transaction. Exactly one allocated workflow task must
match the namespace UUID, physical partition, child ID, run, schedule 2,
pass and task ID. A separate read-only query checks its level is ahead
of the persisted acknowledgement. The runner releases the parent and
checks the resulting child identity and termination at event 3. The
same task must still be pending immediately before SIGKILL and after
reaping the outgoing process, before starting its replacement. The
digest covers the store, physical key, range hash, pass, task ID and
serialized task. Lease metadata is checked separately.

| History | Matching | Old and new PIDs | Partition | Matching SHA-256 prefix across death |
| --- | --- | --- | --- | --- |
| Go | Go to Rust | 35081 → 35266 | 3 | b360a6a5abcf |
| Rust | Go to Rust | 35493 → 35680 | 3 | 04b25c0f7f63 |
| Go | Rust to Go | 35862 → 36049 | root | f31a40752834 |
| Rust | Rust to Go | 36221 → 36405 | 1 | a91e8844b443 |

All four were priority tasks with pass 0 and task ID 1. Each verified
replacement served a fresh run on the same logical queue after five
seconds without stale delivery. Each terminated child retained exactly
three events and zero completion replies. These observations do not
establish fair-store behavior, physical partition selection for the fresh
probe, eventual deletion of the stale row or indefinite non-delivery.
The strict inventory was unchanged.
