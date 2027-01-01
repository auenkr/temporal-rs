# Forward long polls during reset

The existing history_close Continue-As-New case checks close-only wakeup.
The reset metadata case at 1e884a3d3 transfers persistence pages after a
reset. Here the initial owner returns a running cursor through event 4
with no persistence bytes. Pinned Go 6f1263af4e13f70502187053004d4680d582e043
in service/history/api/getworkflowexecutionhistory/api.go sets the run from
the cursor before refreshing mutable state for an exhausted long poll.

On the replacement History owner issue both all-event and close-only reads
without a run ID. Observe both outgoing payloads and 500 ms of silence before
resetting at 4. Require both results before the three-second fixture timeout,
then replay with the explicit original ID. Each must return only termination
at 5 without another cursor. Reject the reset ID paired with the old token.
A fresh current read must instead match the reset run, with failed task at 4
and scheduled task at 5. Use a private unpolled queue so there is no worker
advancing the reset run. The send barrier does not inspect server internals.

[Actions run 53042553498](https://github.com/auenkr/temporal-rs/actions/runs/53042553498)
passed at 80873cd14 with per-connection trace encoders. Both Go controls
and both mixed handovers passed. From reset initiation to both responses,
Rust → Go took 10.77 ms and Go → Rust took 42.97 ms in this run. No
runtime change was needed. This covers PostgreSQL and a single reset.
