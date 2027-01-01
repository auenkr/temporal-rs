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
