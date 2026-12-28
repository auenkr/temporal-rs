# Dedicated global History import evidence

The historical producer based on `2c81a2736` used TestHistoryImport outside the
interrupted probe. Each matrix job measures SECOND in two distinct windows:
active 7234 after owner restart (second stage and commit), passive 8234
after namespace propagation and first delivery (second batch and three
suppression deliveries). Exclude readiness retries, public calls, other
owners and cold reads. Preserve cold import and passive SQL/blob checks.

`global-direct/<method>/target.json` binds the build, pinned Go, binaries,
exact service arguments, PIDs and unique History listener inode before and
after. Standby Go groups worker/matching and, only for Go, History. Each
`calls.jsonl` requires exact method, peer, OK and empty message for every
row. Pair only successful jobs at this revision. These are not HANDOFF,
PEERS or SYNC rows; no historical matrix credit.

## Producer evidence (audit contract `67b1d9bb0`)

The coordinator verified run `52172275731` through the Actions API for
`auenkr/temporal-rs`, workflow `.github/workflows/history-import.yml`. Attempt 1
succeeded at `a2b622ad22c150e99f4d18de75ff443932dfee94` with pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Coordinator confirmed all four
producer jobs passed, including the SQL/blob and bracketed identity gates.

| FIRST | SECOND | Job | Artifact name | Artifact ID |
| --- | --- | --- | --- | --- |
| Go | Go | 161329929824 | history-import-go-go | 18001537810 |
| Go | Rust | 161329929442 | history-import-go-rust | 18001272499 |
| Rust | Go | 161329929803 | history-import-rust-go | 18000977365 |
| Rust | Rust | 161329929723 | history-import-rust-rust | 18001592380 |

Compare adjacent rows within each FIRST, not diagonally. In each artifact
use `global-direct/ImportWorkflowExecution/{target.json,calls.jsonl}` rows
0–1 on `127.0.0.1:7234` and `global-direct/ReplicateEventsV2/{target.json,calls.jsonl}`
rows 0–3 on `127.0.0.1:8234` (zero-based JSONL indices). Both strata passed
the same exact ordered OK/empty gates. Count each method once, not per pair.

This records producer success, not independent archive admission. Uploads
run even on failure and expire after three days. The producer saves one
target per window, not two snapshots or a cross-job report. Run and attempt
are absent from the archives. The Actions API binds all four pairs to attempt 1.
Recheck availability and uniqueness and inspect archive contents before admission.
Keep this evidence separate from strict run `52165116389` at `2c81a2736`.
Do not attribute these results to a later notes or integration commit.

## M2 provenance check

GitHub Actions reported one successful attempt (attempt 1) for run
[52172275731](https://github.com/auenkr/temporal-rs/actions/runs/52172275731)
at the measured SHA above. The attempt's jobs matched all four successful
job IDs. At audit time the run listed exactly one unexpired artifact per
expected name, with the IDs above and the same head SHA. This confirms the
external attempt binding. A subsequent [archive validation](history-isolated-evidence-audit.md) accepted all four artifacts in Actions job 161336408068 and rejected both negative controls.

The integrated fixture enables capture with `HISTORY_IMPORT_PROOF=true` in
the separate supplemental workflow. See [the M2 supplement](history-seven-m2-supplement.md)
for run `52352616911` at `da22940b6` and [the isolated evidence audit](history-isolated-evidence-audit.md)
for admission limits. Keep both results separate from strict inventory counts.
