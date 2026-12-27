# InvokeStateMachineMethod: pinned Go has no success target

M2 base `wip/m2-reverse-guards` (`a844d2a07`), Go `6f1263af4e13f70502187053004d4680d582e043`. Do not classify this RPC as success-tested. There is no registered production remote method to invoke on this pin.

`go/service/history/handler.go:2438` gets the shard registry and engine and calls `ExecuteRemoteMethod`. In `go/service/history/hsm/registry.go`, `NewRegistry` constructs an empty private `remoteExecutors` map. Only `RegisterRemoteMethod` writes it. No tracked Go file calls that function. `ExecuteRemoteMethod` checks the map before deserializing input or calling the executor. Neither a valid HSM reference nor a CHASM method changes this lookup. Rust's `invoke_state_machine_method` resolves the engine and returns the corresponding unregistered error. No production mismatch was established. Rust does not implement a registered executor path; revisit on pin change.

## Evidence and handoff

- Source audit Actions `52118522733`, job `161157712513`, passed at `7c16ee1853c14b05ce4f8943c6ac49d95e35111b`. The temporary branch-only workflow ran `python3 scripts/history-baseline.py remote-registry` from `evals` with `RESULTS` set. This is a pinned-source guard, not an RPC success or a fresh paired server run. The guard also runs in the regular baseline report; the temporary workflow is not needed for integration.
- Prior paired Actions `52051242246`, job `160942558185`, at `68ee3ba3cefa0f70068e454047a03b6a1b0c14d7` reported `exact-rejections-only` for both implementations. Empty method, `Complete` with Nexus path and malformed input, and `missing.method` on an absent workflow each returned `Unknown` with `executor for remote method <name>: not registered`. `checkRemoteMethods` also requires nil results and unchanged database mutable state.
- Integrate the baseline guard and this note only. Keep the inventory rejection-only. A future pin adding a registration needs a real method, valid input/reference, output and state comparison. Injecting a fixture executor into the pinned server would test a different registry.
