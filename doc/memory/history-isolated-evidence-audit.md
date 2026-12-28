# Same-revision History evidence outside the strict checker

Keep `history-rpc-evidence.py` and its strict result unchanged. The supplemental validator produces independent reports keyed by measured SHA and Go pin, not a new coverage total.

## Verified supplemental validator

Actions `52174267830` at `50d3fa6bac992df3f4054c866dc0f5b99cceb0ff` read existing archives only. Each job accepted the original evidence, then separately rejected a missing required member (`incomplete`) and an altered embedded SHA (`revision`) in memory. All six rejection controls passed.

| Validator job | Family | Producer run | Measured revision | Accepted methods |
| --- | --- | --- | --- | --- |
| 161336407788 | replication | 52170507268 | `cdeadac9a74d7a14f99df830b6ef13be60976443` | ReapplyEvents, ReplicateWorkflowState |
| 161336408068 | import | 52172275731 | `a2b622ad22c150e99f4d18de75ff443932dfee94` | ImportWorkflowExecution, ReplicateEventsV2 |
| 161336408120 | stream | 52172433551 | `7dd7fc3ffec38d3587bbb6afcfb78bda771610d9` | StreamWorkflowReplicationMessages (native delivery only) |

Manual `history-isolated-evidence.yml` input `targets` is a JSON array, e.g. `[{"family":"replication","revision":"cdeadac9a74d7a14f99df830b6ef13be60976443","run":"52170507268"}]`. Each job writes `supplement.json` under `history-supplement-<family>-<run>`. Use live artifacts only. The validator requires attempt 1 to avoid ambiguous artifact attribution. It does not reconstruct runner process checks from saved snapshots or aggregate across families. These three measurements have different SHAs; none changes the strict 59 at `2c81a2736`.

## Verified Nexus completion supplement

Validator `06ecf3a142611d24f69a8c21885a07dc05d03e4b` (after `50d3fa6ba`) passed Actions `52174887088`, job `161338418550`. It read only producer `52173317635`, artifact `18000908122` (`history-nexus-window`), at `ca85159411800f81116030cd05e15cfb051796b1`. Manual target: `[{"family":"nexus","revision":"ca85159411800f81116030cd05e15cfb051796b1","run":"52173317635","artifact":"18000908122"}]`.

Both `CompleteNexusOperation` and `CompleteNexusOperationChasm` passed. Each side’s four distinct service PIDs and binaries, Go peers and 7234 listener were checked against the saved proof; the selected History PID and executable matched the second takeover in Go → selected → Go → selected. The producer checked live socket ownership before and after. The validator also required successful scenario summaries and Go reload verification for success, failure and cancellation.

All 15 ordered rows per method matched across Go and Rust, including messages. Each group of five starts with InvalidArgument for malformed HSM failure or Unimplemented for absent CHASM outcome, then two NotFound request-ID controls, OK and duplicate NotFound. Successful indices: 3, 8, 13. Six independent mutations were rejected: missing member, invalid listener inode, wrong measured PID, changed rejection message, missing OK and wrong revision. This covers workflow callbacks only, not Nexus Start, Cancel, standalone operations or HTTP. No strict total changed.

## Admission and reporting

1. Reuse existing successful runs of the expected repository and workflow at the exact tested 40-character SHA. Verify checkout, Go `6f1263af4e13f70502187053004d4680d582e043` and all 79 distinct History proto names. A common base, identical files or a docs-only descendant is not the same revision.
2. Keep the three distinct strict runs: HANDOFF baseline plus DLQ, PEERS and enabled SYNC. Preserve exact outcome matching, unmatched rows, rejection-only rows and the original denominator. Isolated files are not 79-row inventories. Never synthesize absent rows or substitute them for a missing window. Discovery remains partial.
3. For each optional family require one successful run and attempt, successful producer jobs, exact artifact names and paths, and unique nonexpired inputs. Retain the existing 50,000,000-byte archive and below-5,000,000-byte member limits. Reject ambiguous duplicates, missing sides, stale attempts, unexpected method/role/peer or altered counts. Record SHA, pin, workflow, run, attempt, jobs, artifact IDs, file paths, scenario, side and raw row indices or stream fields. Reject invalid submitted evidence; label absent families missing, not failed methods.
4. Report strict results, additional paired unary names (set difference, not summed counts), and native stream delivery separately. Only show an expanded distinct-method set alongside a complete same-SHA strict result. Retain all provenance for overlaps. A successful stream exchange is not a unary OK or a terminal gRPC status.

## Family contracts

**Isolated replication** — `history-direct-replication.yml`, artifact `history-replication-evidence`, `isolated-replication/calls.json`. Check embedded revision, run and pin. Recompute paired indices from each side, not the summary. Require exact full History method, peer `127.0.0.1:7234`, positive History listener inode and service PIDs, selected History implementation and Go Frontend/Matching/Worker. Use the producer's bracketed listener and command checks. Only identical OK rows with empty messages pair; preserve other raw errors without assuming equal text.

- `ReplicateWorkflowState`: 14 ordered codes: Internal ×3, InvalidArgument, Internal ×2, (Aborted, OK) ×2, OK ×2, Aborted ×2. Zero-based paired indices 7, 9, 10, 11.
- `ReapplyEvents`: phase zero only, NotFound then OK ×3 (indices 1–3). Exclude fresh Go successor calls even in the Rust job.

**Global import** — `history-import.yml`, all four `history-import-{first}-{second}` artifacts in one run. Pair SECOND Go versus Rust separately for each fixed FIRST. Under `global-direct/<method>/` require `target.json` and `calls.jsonl`. Validate commit, pin, selected History, Go peers, executable/PID roles and socket inode. Active services are separate; standby groups Go Worker/Matching with History only when History is Go. Require exact full method and loopback peer, OK and empty message on every ordered row. Count each method once across strata.

- `ImportWorkflowExecution`: two active 7234 rows after restart (second stage and commit).
- `ReplicateEventsV2`: four passive 8234 rows (second batch and three suppression deliveries). Exclude initial readiness delivery, cold reads and other owners. Require the producer's SQL/blob and before/after identity checks. Upload runs even on failure; an archive alone is insufficient. Retention is three days.

**Native stream** — `history-native-stream-evidence.yml`, `history-stream-evidence/stream-evidence.json` (artifact/file). Recheck both `go` and `sender` modes, embedded SHA/run/attempt/pin and `stream-evidence-native-{go,sender}` before/trace files. Active Go or Rust History stays on 7234 across the direct reads; the restarted receiver is Go on 8234. Check listener roles, binary, PID and inode. Require `StreamWorkflowReplicationMessages`, actual loopback peer 7234, reader 8589934593, nonempty namespace/workflow/run, two events, and within each leg matching deterministic SHA-256 digests for first/replayed task and source/delivered history. Do not compare random run IDs across legs.

Require `initial epoch < replay epoch <= final epoch`, `0 < start == unchanged <= task < persisted cursor` and task below both exclusive bounds. Opening a stream is insufficient. This is unacknowledged replay followed by live Go receiver delivery and a PostgreSQL checkpoint, not wire ACK capture or Rust receiver coverage.

## Gaps at audit time

M7 confirmed `52170507268` at `cdeadac9a`, artifact `18000416921`, for the two isolated unary methods. Import owner reported `52172275731` at `a2b622ad2` pending; M7 reported stream `52172433551` at `7dd7fc3ff` pending. None belongs to strict run `52165116389` at `2c81a2736`. No shared-SHA union. Replication lacks embedded attempt; import lacks embedded run and attempt and a cross-job pair report. Require unambiguous external job/artifact binding or add producer metadata before admission. Pre/post process equality for those unary families is checked on the runner, not independently reconstructible from one saved target. No checker changes or suite launches in this audit.

## Subsequent M2 evidence

The [integrated supplement](history-seven-m2-supplement.md) supersedes the pending statuses above. GitHub reports [run 52352616911](https://github.com/auenkr/temporal-rs/actions/runs/52352616911) succeeded on attempt 1 at da22940b6e407286abea74a9b5e4006c4e7029c8. The verifier depended on all producers and downloaded artifacts from that run. This first attempt had no prior attempts to mix. The import comparison pairs both second owners for each fixed first owner. The stream result covers delivery to Go.

The verifier records its own attempt in seven.json. The underlying replication and import captures lack independent attempt binding. A later rerun requires separate producer provenance checks before reusing those artifacts. The strict result at 212820d07 remains separate.
