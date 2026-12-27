# ReplicateWorkflowState supplemental evidence

Validator `8375068e8f401ba709bc60cf93af1a9377354b87` passed Actions run
`52187067087`, job `161377815284`. It reused `history-direct-state` from
successful paired producer `52185716955` (artifact `18007026388`), without
dispatching a producer. The supplemental output `history-supplement-state-52185716955`
is artifact `18007036913`, SHA-256 `63d34eeff1fa88925080cddfe609b1d385d31e7df1982612006d97d1e9d732fc`.

Use this isolated target in the supplemental workflow:

```json
[{"family":"state","revision":"2a59533a6df1fd645afbf15a04bfa4cefa8a437b","run":"52185716955","artifact":"18007026388"}]
```

The validator checks the archive digest, producer identity, pinned Go revision,
both service manifests and listener proofs, and 14 ordered calls per owner
against the report. Each lane must show two matching persisted readbacks at
next event 10 and two stale errors consistent with its own transition count.
The two lanes need not have identical transition counts.

All 12 negative controls failed as intended: incomplete archive, wrong Go pin,
wrong run, wrong or missing attempt, invalid listener inode, changed process ID,
missing reported success, missing proof bracket, missing readback, missing raw
call and mismatched revision. This does not change the strict unary checker or
upgrade the log-only run `52182908102` on frozen `04467fbd5`.
