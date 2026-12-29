# Parent-close processor host turnover

[Job 162560689748](https://github.com/auenkr/temporal-rs/actions/runs/52541632269/job/162560689748)
passed on `d04d262fb` with [artifact 18153282532](https://github.com/auenkr/temporal-rs/actions/runs/52541632269/artifacts/18153282532).
Tested the Worker owner's per-host opt-in `feb102e05`, registration
`dd338c521` preserving reclaim pages, and membership identity `c2f22b8f4`
(original `d3c545bff`). On a combined runtime take only the final
evals/cmd/evals/parent_hosts_test.go and .github/workflows/worker-parent-hosts.yml.
Use the owner's finalized placement delta through `b17ab60a7` for integration.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` provided Frontend,
Matching and History throughout each arm. Two Worker processes used the same
implementation within an arm. Go used temporal-system, Rust used only
evals-processor-cbbc818a-17b2-4e80-9188-2b9006929682 with
TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1. Namespace worker count was zero
and eager activity execution disabled. The arms used separate disposable
PostgreSQL databases. Executable checks and stable peer PIDs accompanied
the public histories.

| Worker | A PID | B PID | Restarted A PID | Run submitted offline and recovered |
|---|---|---|---|---|
| Go | 27799 | 27950 | 27966 | 2b48360a-3db7-446e-a319-551afb0492d7 |
| Rust | 28089 | 28224 | 28237 | 4d982c02-776c-4940-b73a-1106ee7dee56 |

Both workflow and activity poll lists first showed only A at
temporal-system@127.0.0.1:7239 and then exactly A and B at ports 7239
and 7249. A completed the first processor. After A exited cleanly B
completed a fresh processor. After B exited cleanly a new run had exactly
start, signal and scheduled events. Restarted A completed that same run.
Both normalized four-phase traces matched. Each completed history had
the expected 12 ordered events, consecutive IDs, two workflow tasks
and one first-attempt activity with the expected owner.

This tests graceful shutdown between jobs and recovery of queued work.
It does not test interruption during a task, fairness, expiry of stale
poller listings, or mixed-language hosts on one queue. The fixture
directly signals an empty execution list. Automatic Rust system polling,
child effects and forwarded requests remain outside this comparison.
