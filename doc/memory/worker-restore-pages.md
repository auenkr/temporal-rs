# Restore pages and heartbeat compatibility

Apply the net delta on wip/dec29-restore-pages above `37e155f72`
([completion and execution routing](worker-restore-refresh.md)).
[Actions 52556040129](https://github.com/auenkr/temporal-rs/actions/runs/52556040129/job/162610610062)
passed at `8963863d4` with runner formatting applied. The final four
formatted blobs match the runner patch. [Artifact 18160725074](https://github.com/auenkr/temporal-rs/actions/runs/52556040129/artifacts/18160725074)
includes both checkpoint encodings, stats, the previous 27 paired rows,
revision, pin and six passing Rust tests. The final workflow is manual.

## Page boundary

Provider::for_namespace binds refresh and completion to one namespace ID.
The driver waits up to 30 seconds for the initial registry version in
500 ms steps, retaining the prior heartbeat. It uses a namespace preemptable
caller, counts once, lists all divisions in pages of 1000, validates all
archetypes before dispatch and bounds concurrency per page. One dynamic
outgoing limiter is shared by all executions of an attempt. The watch
heartbeats and checks the running restore every 15 seconds, including
during a blocked listing or an execution retry. Cancellation drops unfinished
work. A checkpoint advances only after the entire page succeeds.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Rust interrupted
the second listing after the first page recorded one processed and one
skipped. Both encoded the binary next token as `AP/BEQ==`. Rust resumed
from both checkpoints after one stale registry read. It neither counted
again nor revisited the first page. One missing execution and one transient
standby retry yielded three processed and one skipped. Go and Rust agreed
on the Go checkpoint's original start time, including nanoseconds.
Go decoded Rust's interrupted and final heartbeats and executed the final
checkpoint without any count, list or refresh RPC.

The paused-clock controls cover cancellation mid-retry, a stopped restore,
supersession and failover while listing, and the initial registry timeout.
Failover sent FAILED once to the new active cluster. No incomplete page
advanced. Additional controls reject another namespace before refresh or
completion, mismatched registry IDs and a malformed division before Admin
dispatch. An unreadable token restarts the listing. The original dedicated
namespace guard passed.

## Remaining live dependencies

Visibility and Admin were recorded in process. The production visibility
manager adapter, scoped server injection, real cluster routing and heartbeat
storage across process loss remain unverified. The Go SDK test environment
and Rust heartbeat channel do not establish transport durability. A partially
refreshed page can issue repeat RPCs on resume. The Rust watch checks the
registry inline at a tick, so a slow check can pause page progress.
Business-ID-dependent cluster selection, operational metrics, real traffic
limits and stock queue composition remain separate work. This change starts
no pollers and modifies no startup selectors or shared registration gates.
