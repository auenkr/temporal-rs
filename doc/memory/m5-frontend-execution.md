# Frontend workflow execution mutations

Use `frontend-trace.yml`, `scenario=frontend_execution`, `strict=false`
(focused, not full descriptor coverage). The M5 harness at `599b071fb`
checks the listener process and traces public calls to 127.0.0.1:7233.
Only Frontend changes on separate PostgreSQL fixtures; History, Matching and
Worker stay on Go `6f1263af4e13f70502187053004d4680d582e043`.

Actions 51999212684 at `f02e8712d` found Rust Debug escaping NUL in a bad
UpdateWorkflowExecutionOptions mask as `\0`, versus Go `\x00`. Frontend's
field-mask validator now uses the existing Go-compatible string quoter.
Both runs also showed a nonbreaking space after `proto:` in the Go error
versus ASCII space in Rust. The fixture logs the original status and only
normalizes that one separator in the UpdateMask prefix for comparison. It
does not normalize the path, type, status code or details. This is not
byte-identical message parity.

Actions 52001131602 passed at `d25be4178970af6c2297be058e070cffec924b6a`.
The 13 InvalidArgument comparisons include request ID byte length, invalid
execution IDs, malformed links, priority, missing options/mask and invalid
paths including NUL, bell and DEL. Per-side OK/InvalidArgument/NotFound:

- ResetWorkflowExecution 2/3/0: identical retry returns one new run, base
  termination and reset pointer agree, replacement history includes the
  reset failure with both run IDs, replays both signals and completes.
- DeleteWorkflowExecution 2/2/0: running and completed disposable executions
  both disappear from Describe (typed NotFound) and visibility after deletion.
- TerminateWorkflowExecution 2/2/2: default reason and identity and explicit
  reason, identity and payload survive in history. Repeats return SDK NotFound.
- UpdateWorkflowExecutionOptions 2/6/0: masked priority, fairness key and
  weight round-trip and persist through termination with one options event.

This does not cover passive clusters, archival deletion or all option kinds.
The paired run built the release server and exercised the public API; it did
not run the Rust unit-test suite.
