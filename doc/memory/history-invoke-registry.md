# InvokeStateMachineMethod: pinned Go has no success target

M2 base `wip/m2-reverse-guards` (`a844d2a07`), Go `6f1263af4e13f70502187053004d4680d582e043`. Do not classify this RPC as success-tested. There is no registered production remote method to invoke on this pin.

`go/service/history/handler.go:2438` gets the shard registry and engine and calls `ExecuteRemoteMethod`. In `go/service/history/hsm/registry.go`, `NewRegistry` constructs an empty private `remoteExecutors` map. Only `RegisterRemoteMethod` writes it. No tracked Go file calls that function. `ExecuteRemoteMethod` checks the map before deserializing input or calling the executor. Neither a valid HSM reference nor a CHASM method changes this lookup. Rust's `invoke_state_machine_method` resolves the engine and returns the corresponding unregistered error. No production mismatch was established. Rust does not implement a registered executor path; revisit on pin change.

## Evidence and handoff

- Source audit Actions `52118522733`, job `161157712513`, passed at `7c16ee1853c14b05ce4f8943c6ac49d95e35111b`. The temporary branch-only workflow ran `python3 scripts/history-baseline.py remote-registry` from `evals` with `RESULTS` set. This is a pinned-source guard, not an RPC success or a fresh paired server run. The guard also runs in the regular baseline report; the temporary workflow is not needed for integration.
- Prior paired Actions `52051242246`, job `160942558185`, at `68ee3ba3cefa0f70068e454047a03b6a1b0c14d7` reported `exact-rejections-only` for both implementations. Empty method, `Complete` with Nexus path and malformed input, and `missing.method` on an absent workflow each returned `Unknown` with `executor for remote method <name>: not registered`. `checkRemoteMethods` also requires nil results and unchanged database mutable state.
- Integrate the baseline guard and this note only. Keep the inventory rejection-only. A future pin adding a registration needs a real method, valid input/reference, output and state comparison. Injecting a fixture executor into the pinned server would test a different registry.

## Direct capture on 926514692

Actions HANDOFF 52173449835, artifact 18001827657, tested 9265146923460cb9e81dc8da48028bd6ed3f71d3. Both default and legacy DLQ histories recorded the same three outcomes on Go and Rust at 127.0.0.1:7234. `checkRemoteMethods` in `evals/internal/scenarios/history_baseline.go` requires nil response, gRPC Unknown and exact text for each call.

| Existing request | Exact message |
| --- | --- |
| Explicit run, Nexus operation reference, input `ff` | `executor for remote method Complete: not registered` |
| Explicit run, empty method and no reference | `executor for remote method : not registered` |
| Missing workflow, no run ID | `executor for remote method missing.method: not registered` |

The probe compares the existing run's entire `DescribeMutableState.DatabaseMutableState` protobuf before and after the group with `proto.Equal`. This establishes unchanged persisted state for that run across the group. It does not inspect every SQL table or take a snapshot between calls. Single-revision checker 52175587365, artifact 18002535578, reported `rejection-only` for both windows with zero unmatched rows. No additional dispatch was needed.

## Normal-build dispatch follow-up

From `58960e410cbeb1bcd4de0f4abb5f7cc8ba81d386`, the Rust handler now
resolves the shard engine and uses `handler/remote.rs` for dispatch. The
host builds the registry once, matching the startup-only registration in
`go/service/history/hsm/registry.go`. It starts empty on the same Go pin.
The earlier statement about no Rust registered executor path describes the
old implementation. Production RPC coverage remains rejection-only.

`history-rejection-effects.yml` checks the pinned source guard, then compares
`evals/cmd/history-remote-method` with the Rust `remote_method` integration
test before running the standard live server probes. Only the isolated
registries register `fixture`. Compare duplicate rejection and preservation
of the first executor, case-sensitive lookup before decoding, malformed input,
Aborted propagation, serialization failure, binary output and cumulative
executor calls. The Go fixture ignores the environment. Rust counts calls via
a test engine. Both verify the workflow key and machine transition count.
Neither fixture loads an HSM node. A future production registration requires
its actual method, codec, environment access and persistence checks. Do not
infer successful live invocation or generic HSM read/write support from this
registry comparison.

[Actions 53314075735](https://github.com/auenkr/temporal-rs/actions/runs/53314075735/job/165107585286)
passed at `2f11c4adaa22a3d880b044255b341ba189f2abee`. The six registry
trace lines matched exactly, including `0003ff` on the third executor call.
Both live servers rejected `Complete`, the empty name and `missing.method`
with exact Unknown statuses, no details and nil replies. The selected SQL,
mutable state, queue and visibility observations remained unchanged through
the delayed check.
