# Retained native stream provenance

Actions `52189971288`, job `161387130987`, passed at validator
`ee011e2eab967d8a0f60bee48e4dbc76c4437b3c`. Output `18008461794`, SHA-256
`c3bf6ffc47fd137615987372284073101adf5602ddf4024d892bc5ffef30ed41`.
No producer reruns. Supplemental workflow target:

```json
[{"family":"stream","revision":"04467fbd5665f69ae740c43f29a7543a1bc8bb6a","run":"52182898960","artifact":"18005976782","go":"18005354175","sender":"18006490558"}]
```

The validator matches the successful evidence and two namespace-smoke jobs,
verifies all three downloaded ZIP digests against Actions metadata, and records
the artifact IDs, digests, run and revision alongside the raw paired traces.
Use explicit IDs as above to pin the archives; older targets without IDs still
resolve by name within the verified run. Each active listener must differ from
its standby in PID and inode. Both lanes used a Go receiver.

All 48 negative controls rejected: missing member and wrong revision, four
origin mutations per archive, and 17 per lane covering raw/summary divergence,
attempt, owners, reader, peer, event count, replay and history hashes, epochs,
withheld and final acknowledgment, and both bounds. Semantic controls change
both report and capture together so equality alone cannot pass them.

Go task 1048582 and Rust task 1048581 replayed across epoch 1 → 2 with
checkpoint 1048576 unchanged, then reached 2097152 with two delivered events.
The evidence path returns after recording that acknowledgment; it does not
record another post-ack restart. Hashes attest producer comparisons, not
independently rehashed protobuf payloads. This is native delivery only, not
strict unary credit or Rust-receiver evidence.

M2 uses the reconciled validator from `ca61c1bfa` to preserve the import
archive and standby transcript checks alongside these stream controls.
Use the manual target above. The source run predates this integration.
