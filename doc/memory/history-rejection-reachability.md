# History rejection-only RPCs: M6 and M2 decision

Neither RPC has a reachable OK target in the shipped Go configuration at
`6f1263af4e13f70502187053004d4680d582e043`, the gitlink on both `d8558c228`
and `04467fbd5`. This is a source audit of the existing evidence, not a new
run. Keep strict run `52182024993` (artifact `18003944676`) at 70 paired
successes, two rejection-only and seven unobserved. Strict run `52189118720`
on `04467fbd5` reproduced those counts. The [seven supplemental checks](history-seven-supplemental.md)
on that revision use separate evidence. Keep both rejected methods in the
79-method inventory and count neither as a success.

## CancelNexusOperation

`go/service/history/handler.go:2779` returns OK only if the system Nexus
handler's `CancelOperation` returns nil. No handler yields Unimplemented.
`go/service/history/fx.go:300` builds that handler from CHASM Nexus services.
The sole production provider (`go/chasm/lib/workflow/library.go:95`) returns
none without the workflow handler, otherwise one service. Its only operation
is `SignalWithStartWorkflowExecution`, registered via `NewSyncOperation`
(`go/chasm/lib/workflow/nexus_service.go:67`). The namespace flag
`history.enableSignalWithStartFromWorkflow` gates input processing, not
registration of a cancel implementation. Changing the token cannot add one.

Paired `52051269715` and the strict evidence distinguish missing targets
from the registered synchronous target. `evals/internal/scenarios/nexus_direct.go:76`
checks Unknown/NOT_FOUND for missing targets and Unknown with
`handler error (NOT_IMPLEMENTED): not implemented` for the registered one.
CHASM `RequestCancelNexusOperation`, a canceled completion and a successful
History start do not exercise this positive RPC. Reopen when the production
system registry supplies a cancel-capable operation: start it, retain its live
token, call History cancel directly and compare OK and observable cancellation
on both owners. A worker endpoint alone does not change this registry.

## InvokeStateMachineMethod

`go/service/history/handler.go:2438` resolves shard and engine, then calls the
shard HSM registry. `go/service/history/hsm/registry.go:55` creates an empty
remote executor map. Its only writer is `RegisterRemoteMethod` at line 113;
tracked Go sources contain the definition but no callers. Lookup at line 200
precedes deserialization and executor invocation. A valid workflow, HSM path,
input, or CHASM method cannot bypass that lookup.

Source guard `52118522733` is not an RPC pass. Paired `52051242246` checked
three Unknown/unregistered responses, nil results and unchanged mutable state
(`history-invoke-registry.md`). Reopen only with a production registration,
its exact method name and codec, a valid matching state-machine reference and
an output/state oracle. Injected test executors or Nexus services would change
the baseline. Preserve both negative controls; no production fix follows from
these rejections alone.
