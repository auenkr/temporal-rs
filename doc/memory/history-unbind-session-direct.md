# Direct History UnbindSession

Branch `t3/history-unbind-session-direct` from `68ee3ba3`. The audit at
`af0c30bb` lacked direct rows. The existing Matching drain probe does not
prove this History operation. Go pin `6f1263af4e13f70502187053004d4680d582e043`.

Go `service/history/api/unbindsession/api.go` checks running state before
queue equality. A mismatched worker queue succeeds without changing anything.
A matching queue passes nil options to `UpdateWorkerBinding`, releasing the
session and sticky queue. A new workflow task is requested only if unbinding
actually occurred and session activities are pending. The direct RPC returns
workflow-completed NotFound; the separate dead-worker helper suppresses it.

Use a direct RecordWorkflowTaskStarted with multi-session admission and worker
instance key to bind the initial task without changing Frontend feature flags.
Check missing namespace, already-unbound no-op, wrong queue, actual release,
omitted-run replay and closed execution. Compare exact status protos and empty
success responses. Six database/history snapshots verify a real binding before
and after Go and original-owner restarts, then its removal locally and on Go
reopen. The original start event retains the worker queue; no new event or
replacement task is expected for this in-flight task. Go terminates the run
before the original implementation checks the closed error.

One disposable Actions job compares twelve records per leg on fresh stores,
all-Go vs Rust History with Go peers. Artifact `history-unbind-session` holds
revision, reports and logs. Pending results. This does not test actual worker
death, Matching drain delivery, exclusive sessions or waiting activities.
