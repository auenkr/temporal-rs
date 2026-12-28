# Guarded deletion workflows with disposable Go History

Branch `wip/m7-delete-family-go-history` starts at `034bc05ab`. Pick `7879d8040c2ddeacce7756a77a3a29038b8c9242` then `fd5ba3c9193b0720408bd7e1d0ab00efe0e7bb11`. [Initial Actions job](https://github.com/auenkr/temporal-rs/actions/runs/52303104134/job/161754600764) and [final verification](https://github.com/auenkr/temporal-rs/actions/runs/52305141923/job/161761510928) passed. Go was pinned to `6f1263af4e13f70502187053004d4680d582e043`.

The dedicated Actions job starts Go Matching, History and Frontend on loopback with fresh PostgreSQL databases. It omits the Go Worker service. The Go driver creates only the disposable eval namespace and submits two parent workflow starts. The Rust test checks the freshly returned namespace ID and random description before polling. It requires the nondefault delete-namespace-eval feature, explicit ignored-test selection and mock providers. All local activities, page deletion and visibility checks use synthetic responses. There is no real deletion API call or namespace cleanup. The target fixture and fixture-deleted-abcde are strings in workflow payloads. Neither is a registered namespace.

The runner reads server histories through the Go SDK. No child or activity events are synthesized for this job. Final observed runs were:

| Workflow | Run ID | Events | Result |
| --- | --- | ---: | --- |
| Rejected selector | 01a2bcda-a657-78c5-b21d-c36d919a5b2c | 5 | InvalidArgument before markers, activities or children |
| Parent | 01a2bcda-a6a9-7016-a65a-8afa5ca1f8f8 | 18 | Completed after reclamation started with ABANDON |
| Reclamation | 01a2bcda-a6c2-7451-81b9-33ccfe751cc3 | 32 | Waited for execution child and mock visibility check |
| Execution child | 01a2bcda-ba71-79cb-86af-0c53446bbda8 | 12 | Four synthetic successes and one synthetic error |

Both child starts linked back to the initiating parent run and event. The child input protobufs matched the parent initiation payloads. Each remote mock activity completed on attempt one. The page completion and execution child result carried the same counts and the visibility check received one error. No workflow task failed or timed out. The mock local call order matched and the disposable eval namespace retained its original ID and Registered state after worker shutdown.

This verifies one mixed-result page with successful visibility and a rejected selector. It does not cover blocked visibility, retry or takeover on real History. NamespaceDeleted is a mock result. The existing scripted tests remain available separately. No shared worker wiring, default startup or production provider changed.

## Blocked visibility and persisted retry

[Actions 52307432687, job 161769257094](https://github.com/auenkr/temporal-rs/actions/runs/52307432687/job/161769257094) passed on `4dc6b3336411db5ad317f403d3f2fd476975f165` with pinned Go `6f1263af4e13f70502187053004d4680d582e043`. The isolated job sets `FAMILY_BLOCKED=1`. Leaving it unset retains the earlier successful visibility scenario.

[First probe 52306484955](https://github.com/auenkr/temporal-rs/actions/runs/52306484955/job/161766023289) on `18154f422` expected failure attributes in the close-only response. The passing run confirmed that this client saw WorkflowExecutionContinuedAsNew there and WorkflowExecutionFailed in the full history for the same run. Go History's FixFollowEvents in go/service/history/api/get_history_util.go supports this compatibility rewrite. Use the close-only iterator to wait, then read all events by exact run ID for retry assertions.

The rejected selector produced no side effects. The parent completed with ABANDON and the execution child returned four synthetic successes and one error. The visibility activity failed once with nonretryable NoProgress, message blocked and detail 1. Reclamation run `01a2bce7-8b48-7367-b6e0-e6d96f7d8f66` closed after 31 events with the same message, type and detail, now retryable with retry state IN_PROGRESS. Its successor `875079f6-f141-4c7f-9235-b1caa4ab166e` had one start event, attempt 2, both first and continued run IDs pointing to the failed run and a 60-second first-task backoff.

Reclamation recorded only refresh and count local activity markers. The complete Rust mock call list independently excluded DeleteNamespaceActivity. The eval namespace remained registered under its original ID after shutdown. All activities were mocks. The worker stopped during backoff, so this verifies scheduling only. Execution of the retry, exhaustion and takeover remain untested here. No default worker registration changed.

## Natural retry and recovery

[Actions 52308575529, job 161773094794](https://github.com/auenkr/temporal-rs/actions/runs/52308575529/job/161773094794) passed on `1f19e616f87c9b231ef6eb45ae51c5031ddbcf3d`. The same guarded worker now stays alive. With FAMILY_BLOCKED=1 the visibility mock blocks its first check only. The first reclamation run `01a2bcec-a2a8-7ee3-9273-f30253432f55` failed with retryable NoProgress after 31 events without a cleanup marker.

Go History scheduled the first workflow task of attempt 2 exactly 60.001780663 seconds after its start event, with no time skipping. Run `c5c5d60e-bbba-4267-ab0b-4b2a0dafc41e` completed after 32 events. Each attempt started a distinct execution child under the same workflow ID. Each child returned four synthetic successes and one error. After the second visibility check succeeded, History recorded one DeleteNamespaceActivity marker. The Rust call trace independently showed exactly one mock cleanup at the end. The disposable namespace retained its ID and Registered state.

The mock's first-check flag lives in memory. This covers recovery in one worker process. It does not exercise takeover, retry exhaustion or actual deletion. No default starts or production providers changed.

## Worker replacement during natural backoff

[Actions 52322504759, job 161820556723](https://github.com/auenkr/temporal-rs/actions/runs/52322504759/job/161820556723) passed on `75fe2faf00897b17fa77d76374896a47d9f36b4c` with FAMILY_BLOCKED=1 and FAMILY_REPLACE=1. The driver waited for family-eval (PID 24612) to exit cleanly after retryable NoProgress on run `01a2bd36-d55c-7955-a597-1781e9b3a056`. Its call trace ended at GetNextPageTokenActivity without cleanup.

The new family-replacement process (PID 24666) verified the same fresh namespace ID and nonce and launched its workers. Go History still showed only WorkflowExecutionStarted for retry `b6f49348-54fd-4a26-9840-e681e886ecc4` at that point. Its first workflow task was scheduled 60.00144537 seconds after the start event. Workflow task and remote activity identities matched the expected process on each reclamation run and its execution child. The replacement received a clear mock visibility response, recorded the only mock cleanup and completed attempt 2 with 32 events. Both execution children returned four synthetic successes and one error. The namespace remained registered under its original ID.

This covers graceful replacement between attempts with Go services left running. Visibility clearance is configured on the replacement. No mock state transfers between processes. Abrupt exit, replay midway through an attempt, retry exhaustion and real deletion are outside this check. Default worker startup remains unchanged.
