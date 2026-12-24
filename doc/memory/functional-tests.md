# Go's functional tests against Rust services

`go/tests` starts all services in the test process (`tests/testcore/onebox.go`). The workflow
`functional.yml` runs these tests with some services in a Rust process instead, and once more
with all services in Go as the baseline. It reports the tests that fail only with Rust.

## How it works

- `evals/functional/onebox.patch` and `external.go.in` are applied to the `go` submodule in CI only.
  With `TEMPORAL_TEST_EXTERNAL_SERVICES=matching` each test cluster leaves out that service and
  starts `TEMPORAL_TEST_EXTERNAL_SERVER` for it. Without the variable nothing changes.
- The program is `rust/crates/temporal-server/examples/functional_host.rs`: the normal startup
  of the server (`startup::run_with`) with two things replaced (`startup::Overrides`):
  - Membership: the test cluster has static hosts and no ringpop, so the Rust process gets the
    list of addresses (`temporal_membership::StaticMonitor`).
  - Dynamic config: the tests change settings in the memory of their process. Each change goes to
    the Rust process as one line of JSON, and the change returns only once Rust answers `ok`.
- The database is PostgreSQL, because both processes need to share it. SQLite in memory cannot.
- To run Frontend or History this way, dispatch the workflow with `services=frontend` or
  `services=history` (names separated by commas) and add groups of tests to the matrix.
  The names are the same as in the server configuration. Not tried yet with these services.

## What cannot work with a service in another process

Do not count these as differences of the Rust service, and do not remove them from the report:

- Test hooks that act inside the service (`common/testing/testhooks`). In Matching:
  `MatchingTaskHookFactory`,
  `MatchingDeploymentRegisterErrorBackoff`, `MatchingForwardTaskDelay`,
  `MatchingSingleSessionAssignmentError`. The hooks `MatchingLBForce*Partition` act in the
  client and still work if the client is in Go.
- Metrics and logs of that service that a test captures.
- Clusters with TLS or token authorization: `external.go.in` returns an error for them.

A run with Go's own server binary as the external program would show exactly these tests. It needs
a Go twin of `functional_host`, which does not exist yet.

## Results

To recompare artifacts before their seven-day expiry, dispatch with both `go_run` and
`rust_run`. The PostgreSQL table counts log lines, including the external server logs.
A single rejected connection can produce several lines. Ordinary RPC connection refusals
during startup do not indicate PostgreSQL pool exhaustion.

Run 51571764011 left one PinnedCaN failure. The rollback helper expected b_1 but read b_2
at versioning_test_env.go:671. Its Go hook permits a stale routing revision only for the
test namespace. The functional workflow applies rust/functional-hooks.patch to the runner
checkout so Matching observes a namespace marker for the lifetime of that hook. Normal
server builds never read markers. The hook does not bypass the version data revision check.

The comparison in 51577635507 replayed Rust 51571764011 against Go 51550613704.
All seven groups (deployment, nexus, priority, session, task-queue, versioning and
versioning-old) had zero PostgreSQL connection-limit log lines on both sides.
There were 72 Rust-only failures, 3 Go-only failures, no shared failures and no
differences in skips or missing tests. The previous comparison 51556564885 had
105 Rust-only failures. Keep the failures visible even when tests depend on
in-process observations. For example, TestTaskValidatorBacklog requires both
the right loaded count and a Go capture of Matching's DroppedTasksCounter.
The five cases with invalid tasks time out on this combined condition, so this
assertion alone cannot tell us whether Matching removed those tasks.

### Triage of all 72 Rust-only leaves in 51577635507

These counts describe the first blocking assertion. A blocked observation cannot prove
the underlying behavior or telemetry is correct. Do not subtract it from the CI failure count.

| Go suite or standalone test | Leaves | Evidence and classification |
|---|---:|---|
| TestDeploymentVersionSuite | 3 | Capture of worker deployment latency tags in all three variants. |
| TestEagerActivityDispatchSuite | 1 | Capture at eager_activity_dispatch_test.go:98 after both granted activities and their order passed. |
| TestFairnessSuite | 1 | Capture of the obsolete-task client failure at priority_fairness_test.go:777. |
| TestNexusApiTestSuiteWithLegacyErrorPaths | 1 | Missing nexus_task_requests client tag in capture at nexus_api_test.go:705. |
| TestNexusApiTestSuiteWithTemporalFailures | 1 | Same capture with the other error encoding. |
| TestNexusMatchingTestSuite | 9 | Dispatch metric capture at nexus_matching_test.go:179 across eight forwarding cases and non-root dispatch. |
| TestNexusOTELSuite | 2 | Process-local span exporter at nexus_otel_test.go:528. Trace propagation across processes still needs independent verification. |
| TestPartitionScalingSuite | 5 | Empty poll counts derived from PollLatencyPerTaskQueue in scalerCountPolls. |
| TestPollerScalingFunctionalSuite | 5 | PollerScaleDecisionCounter capture at poller_scaling_test.go:434,486,563,654 (two Nexus cases). |
| TestTaskQueueSuite | 29 | 24 dispatch latency captures plus the five combined validator checks above. |
| TestSingleSessionLostAssignmentSuite | 3 | Missing MatchingSingleSessionAssignmentError injection in single_session_test.go. The simulated failed assignment succeeds. |
| TestSingleSessionTaskAddHooks | 1 | MatchingTaskHookFactory runs in Go only. No hook invocation observed. |
| TestVersioning3FunctionalSuite | 9 | All nine hit versioning_test_env.go:671 inside rollbackTaskQueueToVersion. MatchingIgnoreRoutingConfigRevisionCheck was absent. |
| TestSingleSessionAcquisitionUsesNormalPolling | 2 | Unresolved poller placement at single_session_test.go:682 for non-root and pinned parent forwarding. |

Totals are 57 process-local metric or span observations, 13 missing hook injections,
and 2 unresolved cases. No production divergence is established by these failures alone.
The first priority is the two session cases. The sticky poll initiates another read inside
Matching (forwarder.rs), so the Go client's forced read partition does not control that
second client. Branch wip/m4-session-parity mirrors that choice in the functional build.
Keep the production balancer unchanged until the forced-partition comparison is available.

The three Go-only failures were TestQueryWorkflowResult_ContainsWorkflowLink,
TestQueryWorkflow_QueryWhileBackoff and TestWorkflowTaskRedirectInRetryNonFirstTask.

Follow-up 51579345026 passed all four TestSingleSessionAcquisitionUsesNormalPolling
variants on both Go and Rust, with no skips. The functional build supplies the forced
read partition to the second client in Matching. This moves the two unresolved leaves
to the hook category (15 hook-related, 57 capture-related). One run does not rule out
an intermittent failure. No production routing change was required.

Versioning follow-up 51577640045 with the rollback hook passed
TestPinnedCaN_FailedTransientNotificationRefiresDespiteStaleMatching (0.36 s).
Go passed 139 and Rust 138. Both skipped the same three upstream PinnedCaN cases
(CrossTQ_Inherit, CrossTQ_NoInherit, SameTQ). One of the nine rollback failures
persisted despite the hook. TestAutoUpgradeWorkflows_NoBouncingBetweenVersions
read b_1 after rollback to b_0. Run 51583056475 reused the same binaries and failed
all five Rust attempts while Go passed all five. This is a reproducible difference.
The idle b_0 poll starts concurrently with the rollback. Check registration reads
in physical_queue.rs before changing routing itself. The isolated repeat branch
uses the test binary exit code because compare.py indexes by name and repeated
attempts with the same name overwrite earlier results.

Pre-fixes-4 control 51583883258 passed all five rollback trials on Go and Rust.
After both registration reads waited for the pending owner write, run 51584862979
passed five rollback and five stale-Matching PinnedCaN trials per implementation.
This explains the extra failure behind the rollback hook. The full seven-group
comparison has not been repeated with all of the above changes together.

### Combined rerun 51587864664 at 05ddf437 against Go 51550613704

All seven groups again had zero PostgreSQL connection-limit lines on both sides.
TestVersioning3FunctionalSuite passed 304 with 4 shared skips on each side. The
one-time override and query suites passed 13 and 56 respectively on each side.
Neither forced session acquisition case failed. Of 62 Rust-only results, 57 are
the capture assertions above and 4 still need the assignment and task-add hooks.
The remaining TestNexusStandaloneCallbacksTestSuite/TestCompletionCallbacks parent
timed out at 90 s after its children passed. Go appears as absent because compare.py
omits passing parents. Five isolated repeats on each side with the same binaries
(51594026201) passed. The timeout remains unexplained. The two query tests that
previously failed only in Go failed on both sides. The workflow redirect test
still failed only on Go. The seven-group comparison remains red.

The original callback timeout is consistent with waiting for Go parallel test slots.
In the rust-nexus JSONL of 51587864664 the last child pauses at line 1779
(near 13:05:39 UTC) and the first resumes at 13340 (13:06:13). Nested children
of RejectNonNexusCallbacks pause at 13359–13363 and resume at 22520–22524
(13:07:27). These are times in adjacent service logs, since test2json parsed
the file afterwards. The parent budget is 90 s including both waits. Its own active
time was 0.01 s and its longest child took 1.03 s. testcontext/context.go:310
reports the expired deadline at cleanup. Run the standalone callback suite in its
own invocation within the Nexus group. The second invocation excludes exactly that
suite. Both use the same deadlines and contribute results to the same comparison.

With identical binaries from 51587864664, the full Nexus load control 51595220548
failed the parent in all three Rust runs and none of three Go runs. The two
process-local OTEL waits consumed 15–19 seconds apiece with Rust. Split invocation
51595519075 passed the parent three times per side and reported 14 passing
standalone callback leaves on each side. All other Nexus cases ran as well, with
no asymmetric skips. The comparison still failed on the 13 Nexus metric and
trace assertions. Read individual parent pass/fail events for repeated trials.
The summary retains only the last result per name.
