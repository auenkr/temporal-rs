# Remaining-execution heartbeat RPCs

On `ad5d4a3a6`, fixture `9235dba3c` reproduced a missing heartbeat in
[Actions 52508929639](https://github.com/auenkr/temporal-rs/actions/runs/52508929639).
Pinned Go `6f1263af4e13f70502187053004d4680d582e043` sent count 6 and
received the delayed reply before reporting failure. Rust's first observed
RPC after polling was RespondActivityTaskFailed. There was no acknowledged
payload to pass to attempt eight.

The ordinary watch sender can close when the activity returns. The worker
selects completion first and its final has_changed check treats a closed
channel as unchanged. A pending send can also lose the race with completion.
The trace establishes missing delivery, without distinguishing these paths.
Commit `7b28775ac9d58235497e594141fb5e21cbff812c` lets the existing
checkpoint path carry details. Ensure now waits for the count RPC to finish
before returning retryable failure. Existing detail-free callers still send
None. Ordinary throttled heartbeats and transport error policy are unchanged.

[Actions 52509919391](https://github.com/auenkr/temporal-rs/actions/runs/52509919391)
passed both Worker implementations and the Rust handler and scope tests.
[Artifact 18140541802](https://github.com/auenkr/temporal-rs/actions/runs/52509919391/artifacts/18140541802)
contains byte-identical event traces, unchanged before/after snapshots and
the runner formatting patch retained in the follow-up.

Both real Workers polled only an ephemeral loopback gRPC fixture in
evals-reclaim-full. Each performed four SELECT-only PostgreSQL visibility
counts. The fixture delayed heartbeat replies by 60 ms. It checked task
tokens, namespace, identity, payload encoding, count and failure details.

| Attempt and prior state | RPC observations |
|---|---|
| 7, no prior count | Heartbeat 6, acknowledgement, retryable ExecutionsStillExist |
| 8, exact captured heartbeat from 7 | Non-retryable NoProgress, no heartbeat |
| 8, synthetic prior 7 | Heartbeat 6, acknowledgement, retryable ExecutionsStillExist |
| 9, reported undeleted 9 | Non-retryable NotDeletedExecutionsStillExist with detail 9, no heartbeat |

The fixture supplies tasks and retains the previous heartbeat in memory.
It does not test History durability, actual retry scheduling, failed RPCs,
cancellation, or other activities using ordinary heartbeats. No production
endpoint, stock startup, deletion implementation or queue activation changed.
