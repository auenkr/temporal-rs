# Simultaneous loss of Worker claims and batch journal

Run `worker-dual-handoff.yml` manually. It extends the [claims-only
fixture](worker-claims-handoff.md) with a separate disposable journal on
127.0.0.1:55440. Claims use port 55439 and Temporal stays online on its own
store. The launcher and guard use the same journal. Both PostgreSQL data
directories survive their fast shutdown and restart. The old Worker has
already been killed and reaped before either database is stopped.

[Focused run 53085253204](https://github.com/auenkr/temporal-rs/actions/runs/53085253204)
passed all four jobs on `d2becfb17bbc59eb86fdb429bdd5b9ff4dabe01b` with
pinned Go `6f1263af4e13f70502187053004d4680d582e043`. Each restoration order
ran Go → Rust → Go and Rust → Go → Rust. The follow-up retains manual dispatch.

* At each of eight cutovers, the launcher waited at an exact checkpoint of
  four or eight. Preparation exported the real batch plan with exit code 43,
  which cannot authorize launch. Both claims sessions failed while offline.
* Claims first — even after explicit recovery and new admission, the real
  batch guard refused the unavailable journal. The replacement stayed stopped.
* Journal first — the batch guard refused the offline journal, then rejected
  a plan without a fence while claims remained down. The launcher supplied
  the missing-fence input explicitly. The batch guard cannot discover the
  supervisor's state by itself.
* Restoring claims preserved the owner and epoch. Recovery was denied until
  the fixture resolved its own never-sent reservation. Acquisition remained
  denied until explicit recovery. All eight recovery replays returned
  `already-released` without changing the successor. Each job ended with
  three distinct owner receipts. Never clear an unknown provider outcome.
* Ordered snapshots of selection, intent and denial rows matched across
  restart. Only a full batch verification followed by a fresh supervisor
  check unblocked the launcher. The existing history and journal checker
  verified attribution, replay and exclusions. Each job finished on attempt
  three with 11/11 successes, two controls and SQL totals of 14 executions,
  14 current rows, 14 histories, 14 visibility rows, 11 canceled and three
  completed. Inspect `claims.log`, `summary.txt`, `journal.txt` and `sql-*.txt`
  in the four `dual-*` artifacts.

This covers cooperating processes with admission held through launch and
intact durable stores. It does not prove safety under lost data, uncoordinated
pollers, a live source during failure or automatic failover. The runtime and
its defaults are unchanged.

## Delayed source exit

Select `delay_source_exit=true` in the manual workflow to keep the original
Worker alive through both restarts. The default remains the post-reap test
above. [Run 53087201433](https://github.com/auenkr/temporal-rs/actions/runs/53087201433)
passed all four jobs at `523851e426044e013938a831dfcd0e8da2195d12` with the
option forced on by a temporary branch trigger. The final change restores
manual dispatch and exposes the option.

The disposable launcher sends SIGSTOP to its own Worker at four and eight
cancellations. The fixture checks Linux stopped state, parent PID and process
start time. It models the external launcher's registration by recording the
actual PID as pending under the current owner and epoch in the disposable
admission row. No provider claim masks that fence. This does not exercise the
supervisor's own child spawn and registration path.

Across both restoration orders and both language sequences, each of eight
cutovers challenged recovery and acquisition twice with both stores back and
the same suspended child present. Both remained denied. The journal snapshot
was unchanged and no replacement appeared. The launcher then killed and
reaped that exact child and verified the kernel wait status. Recovery and
acquisition were still denied until explicit resolution of the matching
owner, epoch and PID. Clearing the pending PID alone left acquisition denied.
Explicit recovery, new admission, replay of the old release, full batch guard
and a fresh ownership check preceded replacement. The launcher serialized
all starts after confirmed exit.

All eight replays returned `already-released` with successor state unchanged.
Each job had three distinct receipts, checkpoints 4 and 8, 11/11 on attempt
three, two exclusions and SQL totals of 11 canceled and three completed.
See `claims.log`, `summary.txt` and `sql-*.txt` in each `dual-*` artifact.
This covers a suspended process. A source still dispatching work or an
untrusted launcher remains outside the evidence. No runtime changes were made.

## Live cancellation during dual-store loss

Select `inflight=true` in the manual workflow. It implies delayed exit. Both
inputs default to false. The [Frontend overlay](../../evals/worker/testdata/inflight_overlay.py)
is applied only to the disposable Go build in this mode. The Workers retain
their original cancellation logic. The fixture admits requests four and eight
one at a time, closes admission for further cancellations and waits before
forwarding the admitted request to real History. Both databases are stopped
before forwarding. The source stays alive and unsuspended while History
accepts the request. The overlay withholds the successful reply until both
stores return and attempted takeover is denied. Any extra attempt before
launch permission is rejected and fails the trial.

[Run 53090276860](https://github.com/auenkr/temporal-rs/actions/runs/53090276860)
passed all four jobs at `f511485d418526d0e65cb35f9619c8306f94f249` with the
mode forced on. The final change restores manual dispatch. Both restoration
orders ran Go → Rust → Go and Rust → Go → Rust. Across eight outages:

* The target pair and deterministic request ID matched the admitted request
  and History acceptance. Rust had a matching unconfirmed intent before the
  outage and through restart. After reply its confirmed winner matched that
  ID. Go had no Rust intent for the target. The full guard checked the stored
  History cancellation IDs and stopped ledger before admitting a successor.
* The launcher suspended the source only after the exact checkpoint. Exit,
  pending PID resolution, release replay and fresh admission checks remained
  mandatory. All eight old releases replayed as `already-released`.
* Each job recorded 11 distinct dispatch pairs and request IDs, no extra
  attempts, checkpoints four and eight, 11/11 on attempt three and two
  exclusions. SQL reported 14 executions, 11 canceled and three completed.
  Inspect `claims.log`, `dispatch-*`, `admitted`, `committed`, `summary.txt`
  and `sql-*.txt` in each `dual-*` artifact.

[Earlier Rust-first claims-first job](https://github.com/auenkr/temporal-rs/actions/runs/53089069903/job/164396149251)
at 0.125 operations per second attempted target five before the launcher
observed the fourth checkpoint. The gate denied it before History. The
fixture failed closed at four saved and visible without launching a successor.
The passing mode uses 0.072 operations per second to allow heartbeat delivery.
Pacing alone cannot fence a live source. The external admission gate and
cooperating launcher are assumptions. This test covers a delayed successful
reply with durable attribution. It does not establish safety for discarded
replies, missing durable data or unfenced production traffic.

## Original cancellation success permanently discarded

Set `lose_reply=true` to enable the live and delayed-exit controls together
with reply loss. All three manual inputs default to false. This mode uses the
same external admission gate and 0.072 operations per second as the live test.
After History accepts the held request with both stores offline, the isolated
Frontend records `lost` and returns `Unavailable`. It never delivers the
original success. A later RPC can obtain its own response. The gate permits
only the same namespace, workflow, run, deterministic request ID, identity
and reason through the closed boundary after an explicit retry permit.
Other targets remain fenced until the launcher authorizes the successor.

[Focused run 53092195263](https://github.com/auenkr/temporal-rs/actions/runs/53092195263)
passed four jobs at `cdc3348be72fca64df8f81f03be7ec7e83928db3`. The final
follow-up restores manual dispatch. Both restoration orders exercised both
Go → Rust → Go and Rust → Go → Rust. Each of four Go and four Rust source
cases recorded exactly one matching retry at the Frontend. This is an RPC
count. It does not identify which client retry layer issued the request.

* All eight admitted keys matched the lost success, retry and exact stopped
  run. The handoff guard independently checked the persisted History winner.
  Rust also required the original unconfirmed intent and matching confirmed
  winner. Go targets had no Rust intent.
* Acquisition and recovery remained denied with the live source and again
  after reap until explicit PID resolution. All eight release replays returned
  `already-released` without changing successor ownership.
* Each job retained 11 unique target pairs and request IDs, checkpoints four
  and eight, one cancellation event per selected run, two exclusions and
  11/11 credits on attempt three. SQL showed 11 canceled and three completed
  executions. See `claims.log`, `lost`, `retry-*`, `summary.txt`, `journal.txt`
  and `sql-*.txt` in the four `dual-*` artifacts.

This covers losing the original success with intact History and eventual
retry connectivity. It does not cover losing every subsequent response,
erased History or absent external admission control. No runtime change was
needed.

## Bounded loss of all cancellation replies

Enable only `loss_window` on the manual workflow to imply the three earlier
fault controls. All default to false. The disposable Frontend substitutes
Unavailable for the original History success and every exact retry result
(including errors) admitted over the next three seconds while both stores
are down. Later retries wait for restoration and permission. Each cutover
requires a real retry, matching `attempt-retry-*` and `discarded-retry-*`
keys and no checkpoint during the window.

[First run](https://github.com/auenkr/temporal-rs/actions/runs/53093971334)
reached both handovers but all four observers timed out at 10/11 visible.
Only this mode extends the outer count observation from 180 to 220 seconds.
Pacing, nested waits and terminal requirements remain unchanged.

[Focused run](https://github.com/auenkr/temporal-rs/actions/runs/53096175811)
on `0e521176ec647e7212d709955f5f59a5d3a21f8a` passed Go → Rust → Go
and Rust → Go → Rust with claims first and journal first. The branch push
selected the fault settings directly. Manual controls were restored afterward.

* Across eight cutovers the fixture suppressed eight original successes and
  sixteen retry results. Each Go source retried three times inside the window
  and once through the restoration gate. Each Rust source retried once inside
  and needed no later cancellation RPC. Exact-run History winners matched
  the deterministic request IDs and Rust confirmed its original intents.
* Each claims.log recorded two fenced handovers and three distinct releases.
  Recovery remained denied until confirmed exit and explicit PID resolution.
  Successor launch still required fresh ownership and the batch evidence guard.
* All four summary.txt files showed checkpoints 4 and 8, attempt 3, 11/11
  reported and two controls. Each selected run had one cancellation effect.
  SQL verified 14 histories, 11 canceled and three completed per job.

History remained available in these isolated loopback fixtures. Permanent
loss of History evidence and autonomous takeover are outside this result.
No production change was required.

## Namespace ownership and external process recovery on batch 11

Base `52050a59d6000f02494306739e541dd0c78eb695` pins Go
`6f1263af4e13f70502187053004d4680d582e043`. Only the dual-store fixtures
and their notes were carried forward from `8c7ecc225`. Keep the batch 11
journal implementation.

Go's service.go starts membership and the system and per-namespace managers.
PerNamespaceWorkerManager unregisters callbacks and waits for background
loops on stop. Its worker checks allocation and namespace identity, retries
after rate limiting and stops the previous Worker before starting the next.
The Rust manager already serialized drains, but could use a plan computed
before waiting for capacity or draining a previous Worker. Recheck placement
after both waits while retaining the reservation for the same ownership
period. This also checks cancellation and namespace identity again.

[Actions 53145718584](https://github.com/auenkr/temporal-rs/actions/runs/53145718584)
on `e53ad6cd5ae4efe09238c78c07e93b12777cfb31` ran the regression against
its parent's runtime first. It observed the stale component start after
ownership moved during drain. All four namespace runtime tests passed with
the change, including fresh reacquisition, retry and independent per-host
placement. The test controls the ring inside Rust. It does not establish
distributed exclusion across independently polling processes.

[Mixed recovery 53145541005](https://github.com/auenkr/temporal-rs/actions/runs/53145541005)
tested supervisor commit `52149ee2efbf140a6bc135c6e68346675540df6c`
before the separate namespace change. All four loss-window jobs passed
both source directions and restoration orders. Each artifact showed two
successful resolutions and twelve denials, three distinct releases, eleven
unique requests and 11/11 credits with two controls. SQL showed eleven
canceled and three completed executions per job.

The fixture now registers the launcher's existing child via Reserve and
Register. After the original supervisor is joined and the launcher confirms
the child's exit, ResolveReaped clears only the matching pending reservation.
A wrong owner, epoch, PID, outstanding synthetic claim, duplicate resolution
and replay after succession were each denied. Recovery and acquisition remain
separate. The loopback supervisor trusts its external caller to substantiate
the reap. A missing database backend alone cannot establish process exit.
There is no automatic orphan cleanup, production provider integration or
shared polling. Manual defaults remain off.
