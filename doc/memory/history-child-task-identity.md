# Child completion racing parent-close termination

The observed rejection is reproducible with pinned Go History. The evidence
supports a race between child workflow task completion and parent-close
termination. There is no demonstrated Rust-specific rejection here.

## Retained evidence

[PEERS 52448770251](https://github.com/auenkr/temporal-rs/actions/runs/52448770251)
at `7dd31d2951043e7793bda996d8aecbf97c2b25fb` passed child_workflow on
both sides. Artifact 18115517174, history-peers/rust/calls.jsonl line 117,
records frontend RespondWorkflowTaskCompleted on 127.0.0.1:7234 with
Unknown and "Workflow task not found." The fourth top-level start in
the scenario corresponds to the termination policy case. The window lacks
workflow, run and task IDs, so the original row cannot be conclusively
assigned to a particular execution. [Saved union 52453198995](https://github.com/auenkr/temporal-rs/actions/runs/52453198995)
artifact 18116497766 retains that unmatched row. Its strict result stands.

## Paired reproduction

[First probe 52454047451](https://github.com/auenkr/temporal-rs/actions/runs/52454047451)
passed both scenarios but failed reporting because the full inventory
requires 22 scenarios. Go calls.jsonl line 230 shows the exact rejection
in the ordinary SDK case, without holding that task. Go child run
`01a2c040-d88a-70d0-bdf1-4bffb19f8128` had attempt 1, scheduled event 2,
started event 3, WorkflowTaskFailed 4 and WorkflowExecutionTerminated 5.
The trace reports Unknown via grpc status.Code on the converted error.
serviceerror.ToStatus returns NotFound for that same error.

[Focused run 52456207099](https://github.com/auenkr/temporal-rs/actions/runs/52456207099)
passed at `b7c89a0b0569b02f244be32e00670c5f7f482c2f`, artifact 18118206737.
Only History changed against Go `6f1263af4e13f70502187053004d4680d582e043`.
The separate child report checks peer identity and both error classifications.
The ordinary case completed the task before termination in five runs.
One Go case terminated before pickup. Neither ordering requires a late reply.

The controlled parent waits for a signal after its child starts. A dedicated
poller holds the token until the parent closes and the child's persisted
termination reason is "by parent close policy". All three Go and three Rust
cases linked the failed task at 4 to the token's schedule 2 and start 3,
followed by termination 5. Each late completion returned typed NotFound
with the exact message. Event IDs and types were unchanged afterward.
Example Go and Rust runs were `01a2c04f-9ed0-7ba1-ad37-a15b3ac0cbfb`
and `a3fa2bfd-f869-4086-8ebe-0fbe804181a3`.

The control proves equivalent behavior for a known stale token. It does
not measure relative race frequency or explain other unmatched rows.
No production behavior, strict gates or combined refs changed.
