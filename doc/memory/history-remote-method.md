# InvokeStateMachineMethod — 2026-12-27

`t3/codex-history-remote-method` starts at the formatted Nexus tip
`1ce8266a9770fbe1262a65bb7fc307769eb520a0` (direct Nexus run `52038194761`
passed including the formatting gate). History handoff run `52038516172`
passed at `b181caaae97fc17e910fa14370a0ae47c85b4dca` with `scenario=history_handoff`,
`frontend=go history=rust matching=go worker=go iterations=1` and default
trace flags. `historyBaseline` records the actual 127.0.0.1:7234 peer and
verifies listener and executable identity before and after direct calls.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` resolves the shard
and acquires its engine before `hsm.Registry.ExecuteRemoteMethod` looks up
the method. There are no calls to `RegisterRemoteMethod` on this pin.
Lookup therefore rejects before deserializing input, accessing a workflow
or inspecting the reference. Rust preserves engine acquisition and returns
the same Unknown status and `executor for remote method <name>: not registered`.

Both owners rejected `Complete` with a path and invalid bytes, an empty
method with no reference, and `missing.method` on an absent workflow.
The first two target a real completed workflow. Database mutable state was
protobuf-equal before and after; SQL next event ID stayed 6 and CHASM bytes
were unchanged across shard reacquisition. The inventory reports
`exact-rejections-only`, not success. Revisit dispatch, deserialization and
positive persistence coverage if the Go pin adds a remote executor.
