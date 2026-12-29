# Namespace deletion parent through child start

On `485874456` take shared contract `88ddf53f2` once (also used by M6),
then `52d98d235` and `afbe462a2c88dc8ff29ba0337fd0688aae7494ad` together.
No server registration or live deletion. The helper accepts the original
selector, applies execution defaults and calls validate_and_mark exactly
once. Only after successful rename does it start the reclamation child
with the resolved ID and deleted name. The parent awaits startup, not the
child result. Startup errors propagate.

[Initial comparison 52244796114](https://github.com/auenkr/temporal-rs/actions/runs/52244796114)
found that Rust inherited parent timeouts. Pinned Go
`6f1263af4e13f70502187053004d4680d582e043` emitted three present zero
durations despite 2 h execution, 1 h run and 10 s task timeouts on the
parent. The shared Rust child command now preserves supplied durations
including zero and emits the empty header. The parent supplies a present
zero maximum retry interval. Go also returns a partially populated result
on rename failure; the fixture uses the error type, not a blank name, to
distinguish it from a rejected child start.

[Actions 52245701587](https://github.com/auenkr/temporal-rs/actions/runs/52245701587)
job 161565146498 passed; artifact 18030875793 contains mock tasks, both
command sets, histories and logs. Four cases use a loopback fake workflow
service and mock activities, not a Temporal cluster. The pinned Go SDK
receives one synthetic task; the Rust runtime processes the same bytes.
The stub child must never execute. Both traces require all six local
activities in order with resolved arguments. Three successful renames
produce protobuf-equal StartChildWorkflowExecution attributes including:

- Type temporal-sys-reclaim-namespace-resources-workflow and ID that type
  plus /resolved-deleted-abcde. The workflow queue is inherited from the
  parent, not the dedicated deletion activity queue.
- Abandon parent close, TerminateIfRunning reuse, initial retry 60 s and
  three maximum attempts.
- Flattened JSON, null page token, zero time, integer nanosecond delay,
  default limits and concurrency constrained by both page count and 256.

Rename rejection produces no child command. For each producer the test
builds three starts, three already-exists failures and one rename failure.
Both runtimes replayed all 14 histories without activity implementations
and checked the observed parent outcome. No child completion event exists.
The workflow library also passed 41 tests. These are constructed histories,
not durable dispatch, real mutations, reclamation execution or exact
terminal failure-protobuf parity.
