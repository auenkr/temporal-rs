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
