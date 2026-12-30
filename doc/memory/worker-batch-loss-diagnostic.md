# Batch heartbeat after Frontend loss

[Failed job 162941906724](https://github.com/auenkr/temporal-rs/actions/runs/52642395287/job/162941906724) at `b318dd213` reached the expected page fetch deadline after 9.938 seconds. The restarted Frontend passed cluster readiness after 10.198 seconds of outage. The test observed the failed attempt 9.754 seconds later. History retained page 1 with two successes and no errors. The restarted Frontend had no `held` marker. The test stopped before launching the second Rust Worker. The preceding Rust → Go case and [both Go controls](https://github.com/auenkr/temporal-rs/actions/runs/52642395287/job/162941906726) retained six successes and repeated two requests. The original logs do not prove a heartbeat timeout or its cause.

## Focused dispatch

After coordination, dispatch `worker-batch-failed-attempt.yml` with only `diagnose_loss=true` on the isolated branch. This builds the disposable binaries and runs `live (loss, rust)` with both replacement implementations in the original order. Leave the input false for the original workflow. No dispatch is required to publish the branch.

The runner instruments `temporal-workflow` in its checkout only. The real Frontend dies during a held fetch and restarts after the Worker logs the fetch failure. No proxy, readiness barrier, new retry, timeout change or checkpoint fallback is introduced. The original assertions still require the held checkpoint to match History, the original failure reason, retry attempt, target effects, repeated request IDs and final counts. The diagnostic upload runs even if the comparison fails.

## Reading the trace

Use the `batch-loss-diagnostic` artifact or verbose job log. Match the first Worker PID from each subtest. Process logs are emitted during cleanup, so order by embedded Unix milliseconds within the subtest. Correlate logical calls by PID and RPC ID.

- `crash_ms`, `fetch_failure_seen_ms` and `restart_ms` bracket the outage. The fetch timestamp reflects the existing log poll. `health_membership_ready_ms` marks successful independent cluster health and membership probes. `test_client_describe_ok_ms` marks the fixture client's first successful Describe after restart. Neither proves Worker connectivity.
- `unsent`, `failed` and `ended_by_server` show the final flush decision. For heartbeat and failure report calls, `send` records each client attempt and remaining budget, `answer` records the attempt outcome, and `final` records the result returned by the retry loop. `error=None` means success. A missing final line alone cannot establish a deadline.
- `frontend` records the receiving PID and page. `after_hold=true` means the held-fetch marker existed. Compare the `held` bytes with `saved` at attempt two. The Frontend gate's `first` file may be rewritten by a restarted process. A handler entry or `forwarded` marker alone does not prove persistence.
- If attempts fail after readiness, inspect the error and whether the handler saw them. A last failed attempt before readiness followed by a deadline with no further send is consistent with retry backoff consuming the remaining budget. A successful heartbeat followed by stale saved data calls for History-side investigation. A missing flush despite buffered progress calls for checking the Worker decision. The trace observes client attempts and handler entry, not TCP handshake state.

Instrumentation can affect timing. A passing run alone cannot establish why the original run failed. No production remedy is asserted here.
