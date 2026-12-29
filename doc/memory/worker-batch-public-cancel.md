# Public batch workflow cancellation

[Actions run 52478162903, job 162345897611](https://github.com/auenkr/temporal-rs/actions/runs/52478162903/job/162345897611)
passed at `728b9b58e64fe6cc2e706614d5aff3dcecd79fb0`.
[Artifact 18127211521](https://github.com/auenkr/temporal-rs/actions/runs/52478162903/artifacts/18127211521)
is `temporal-worker-batch-cancel`. On `248830f6e` take `9f56d4615`
and these notes. Skip the temporary trigger and cleanup `2ef44eb2b`.
The restored manual-only workflow is Public workflow batch cancellation.

The existing lifecycle termination, signal checkpoint swap and queued
signal tests do not check workflow cancellation. This comparison follows
the explicit TargetExecutions case in pinned Go
`go/tests/workflow_api_batch_cancel_test.go` at
`6f1263af4e13f70502187053004d4680d582e043`. It uses official Go SDK
v1.51.0 and public APIs, with no test overlay or production changes.

Frontend, History and Matching stayed Go. The system Worker ran the batch
workflow and activity. A separate SDK worker polled only sdk-canary for
the four application workflows. Each arm had a disposable namespace
and PostgreSQL pair. The launcher checked PIDs, executable paths and
service arguments before and after. Rust used worker-batch with its
process batch namespace checked against the dedicated namespace.

| Arm | Workflow and activity owner |
|---|---|
| gggg | temporal-system@runnervmdxvd2@evals-canary-2d461c17-f91a-4546-982e-8fffee29318c |
| gggr | temporal-system@rust-worker-22375@evals-canary-48d57ebe-0e54-41c6-80b0-4106b64761dc |

Both owners passed the following separate checks.

* StartBatchOperation addressed three explicit workflow/run pairs.
  Describe confirmed the target list, operation type, identity, reason,
  three successes and zero errors. List reported the completed cancel job.
  The job history bound all workflow task starts and the single activity
  start and completion to the expected owner on attempt one.
* Each target recorded exactly one cancellation request from batch-canceler
  with cause "scoped cancellation". Each SDK result, final history event
  and public visibility row confirmed Canceled for that run.
* The untargeted control was still queryable and Running after all three
  cancellations. It had zero cancellation requests and completed only
  after receiving its own finish signal.
* Public workflow visibility returned four application rows. The batch
  job was listed separately. After shutdown, SQL matched five executions,
  five current pointers, five full histories and five visibility rows
  including the batch job, with three canceled and two completed.
* Six mutations per arm rejected false success counts, a swapped target,
  wrong requester, cancellation of the control, wrong terminal state and
  wrong batch activity owner.

See runs.json and the run-keyed histories, batch.json, list.json,
control-open.json, visibility.json and sql-<arm>.txt in the artifact.
This evidence covers explicit workflow targets only. It does not cover
query selection, standalone activities, Worker replacement, retries,
cross-namespace behavior or exactly-once transport.
