# Workflow Nexus operations on same-namespace worker queues

[Actions 53153373943](https://github.com/auenkr/temporal-rs/actions/runs/53153373943)
passed at dd6c3d6f68a8fc33b77c577496f76a4bb9bc563f against Go
6f1263af4e13f70502187053004d4680d582e043. Dispatch history-direct-reapply
with nexus_rejections=delivery. This checks formatting without editing the
build inputs. The earlier [53152697932](https://github.com/auenkr/temporal-rs/actions/runs/53152697932)
formatted on the runner and did not yet exercise cancellation retries or
synchronous success.

The fixture uses real Go Frontend and Matching, disposable PostgreSQL, a
new worker endpoint and separate workflow and Nexus queues per case. No
external endpoint is contacted. A raw poller responds through Frontend.
Async completion uses the actual worker callback token on the loopback
History CompleteNexusOperation RPC, not an HTTP callback. Matching dispatch,
worker polls and endpoint registration are dependencies, not evidence for
Rust Frontend or Rust Matching. Neither service was changed.

* Go and Rust each completed a synchronous operation with the original
  payload, scheduled ID 5 and request ID, then scheduled a workflow task.
* Both Go→Rust and Rust→Go retried a worker UNAVAILABLE response with
  unchanged request ID and payload, accepted async start, then changed
  History owners at next event 8. The old process exited first. The
  replacement verified unchanged execution data/version and a higher
  shard range. The four observed range transitions were 2→3→4→5→6.
* In normal delivery the workflow task completed at 9, cancel request 10
  referenced 5, the worker rejected the first cancellation as retryable,
  and the second had the same token and attributes. Cancellation ACK 11
  referenced 10. This is not an operation terminal event: successful
  completion still applied once, with 13 events total.
* In the race, completion arrived while the workflow task was started.
  The command still recorded cancel request 10 before buffered completion
  11. Only a terminal event matching the scheduled ID permits this missing
  operation case. Both owners ended with 12 events. Both scenarios rejected
  duplicate completion with NotFound and unchanged full history. The four
  earlier invalid command histories also survived Go takeover unchanged.

The Rust command path uses existing legacy HSM event application, task
generation, operation timers, retry state and callback handling. Endpoint
resolution scans version-consistent persistence pages by name; delivery
rechecks the ID and requires a worker in the caller namespace. This is not
the Go cached endpoint registry. System, external, cross-namespace and
nonempty-header scheduling, CHASM workflow rollout, and unresolved older
cancel IDs without matching buffered evidence remain guarded. No CHASM or
replication runtime changes. This does not prove every terminal failure,
deadline, callback transport, or a handoff while a retry timer is pending.
