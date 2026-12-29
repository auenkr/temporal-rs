# Deployment parent controller provisioning

Take the cumulative delta after `03ba5a4f9` on `wip/dec30-deployment-provision`. That base is the earlier interruption branch plus the scoped poller lint fix equivalent to `3ad6196f6`. Skip the duplicate lint pick if already integrated. No Worker selector, server startup or service registration changed.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` handles compute creation in workerdeployment/workflow.go. The isolated Rust parent now sends UpdateWorkerControllerInstanceFromDeployment before StartWorkerDeploymentVersionWorkflow. It passes the full scaling group in an upsert without a field mask and carries the returned summary through the version start, deployment state and memo. On failed version start it requests DeleteWorkerControllerInstanceFromDeployment and returns the original startup failure even when cleanup fails.

[Actions 52592555467, job 162737515218](https://github.com/auenkr/temporal-rs/actions/runs/52592555467/job/162737515218) passed on `cb079226e`. [Artifact 18175957342](https://github.com/auenkr/temporal-rs/actions/runs/52592555467/artifacts/18175957342) contains the generated histories, task inputs, Go and Rust replies, comparison log and applied formatting patches. The manual deployment-provision workflow captured pinned Go commands against a local mock WorkflowService on the runner. Both runtimes replayed six synthetic histories. Rust matched 23 workflow tasks and 72 ordered commands and passed focused Clippy.

* Success used a reported summary different from the requested provider and regions. A second success supplied no activity result.
* A nonretryable controller application failure prevented version start. Version startup failure scheduled cleanup. A separate cleanup failure used a different message to verify failure precedence.
* An existing version with the same request ID scheduled no activity.

Only the isolated provisioning parent opts in. The default registry continues to reject compute creation. Activity results were supplied by the fixture. No controller was provisioned, no provider was contacted and no real scaling occurred. Remaining work includes a namespace-bound controller update client, cleanup binding, version-level scaling updates, multi-group evidence, non-application failures and live recovery. Version-limit eviction remains guarded.
