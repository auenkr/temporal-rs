# Frontend streaming dispatch inventory

At main `a16b5b637`, run 52675556827 job 163024381464 reported
AdminService.StreamWorkflowReplicationMessages as the only tonic default.
The AdminHandler trait implements it explicitly before the unary macro
repetition and forwards it to replication_stream. The unary invocation
alone cannot describe this service.

Focused Actions 52735613846 job 163215850496 checked the inventory on
`49ac0ee9b` with both pinned submodules. All 123 Workflow, 52 Admin and
15 Operator declarations had handlers. Removing the explicit stream
signature in the runner checkout dropped the count to 189 and changed
that RPC to tonic-default. The temporary workflow is not needed on main.

Dispatch is not behavioral parity. For follow-up, History's
`handler/replication.rs` rejects tiered and isolated reader ACKs and
non-single reader layouts. Compare pinned Go reader state and persisted
watermarks before widening those paths. Single-reader stream evidence
does not establish multi-lane resume or independent ACK durability.
