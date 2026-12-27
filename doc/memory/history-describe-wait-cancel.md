# Pending standalone Describe interruptions after History replacement

M2: apply `af5ba7a1d7d7ac077539cac817cccea7c023f7bc` on `bb559bf9c` plus this note. No Rust change. Actions `52143479823`, paired job `161237621325`, passed pinned Go `6f1263af4e13f70502187053004d4680d582e043` controls and Rust History with Go peers. Dispatch `history-standalone-wait-swap.yml` to rerun the existing selector with the added scheduled-run probes.

The earlier fixture tested buffered waits on closed runs and wake on completion. The new cases take the scheduled token issued before PID replacement, submit it after takeover, observe gRPC OutPayload with retries disabled and require the call to remain pending for 500ms. Explicit cancellation must return nil response and Canceled. A two-second client-only context timer must return nil response and DeadlineExceeded. The wrapper hides only Deadline() from gRPC, keeping Done and Err, so the client timer wins without sending a shorter deadline to History. These are client-visible codes, not server-generated statuses.

In contrast, the ordinary propagated five-second deadline produced empty OK after about four seconds on the still scheduled run. This is intentional: pinned Go `chasm/lib/activity/handler.go` and `common/contextutil/deadline.go` reserve the response buffer. After each probe all execution and CHASM SQL fields including db_record_version matched the prior snapshot. A new pending wait using the identical token woke on pickup and matched fresh started Describe except for the existing state-size estimate exclusion. The existing completion wake and closed-run gates also passed.

| History replacement | Scheduled run | Canceled / local expiry / buffered OK |
| --- | --- | --- |
| Go → Go (first of three) | 01a2b884-0ac4-79b1-9bdc-2b48fc0402ce | 527ms / 2.028s / 4.002s |
| Rust → Rust | be9e4126-408d-477a-84c7-ee30eecc2127 | 528ms / 2.027s / 4.003s |
| Rust → Go | b81c10d4-d0bd-4fb7-b054-767b8da74ddd | 531ms / 2.026s / 4.001s |
| Go → Rust | 01a2b889-4e6b-7855-acd6-a27aec55344a | 527ms / 2.026s / 4.003s |

Interruption timing includes the post-call SQL check. This verifies resubmission after takeover, not survival of an open stream through process loss, registration inside History or internal waiter cleanup.

## History process loss while Describe is already pending

M2 pick `3e7f437817eff2ae7fd61a9085ec3762d87ceb92` on preserved `ed7c49bed`.
[Actions 52145300060](https://github.com/auenkr/temporal-rs/actions/runs/52145300060)
paired job 161243432018 passed the three pinned Go controls first, followed by
Rust→Rust, Rust→Go and Go→Rust. No production changes. The wait-swap selector
now uses SIGKILL instead of graceful stop. Other selectors retain their prior
replacement paths. The earlier branch retains graceful replacement coverage.

For the scheduled successor, send the original long-poll token on separate
retry-disabled connections to History ActivityService and Go Frontend. Require
both OutPayload events and 500 ms without a response. Compare the full SQL
snapshot, kill History alone, then collect both outcomes before starting the
new process. All twelve RPCs returned nil response and Unavailable while the
20 s context was live. Direct calls reported `error reading from server: EOF`.
Frontend reported connection refused dialing 127.0.0.1:7234. Assert the code
and nil response and record transport text separately.

| History | PIDs | Direct / Frontend observation after kill (ms) |
| --- | --- | --- |
| Go → Go | 15493 → 15729 | 6.2 / 257.9 |
| Go → Go | 15729 → 16233 | 9.4 / 264.5 |
| Go → Go | 16233 → 16763 | 9.7 / 294.7 |
| Rust → Rust | 26766 → 27003 | 8.9 / 276.2 |
| Rust → Go | 27003 → 27514 | 9.2 / 292.2 |
| Go → Rust | 27514 → 28035 | 6.9 / 268.0 |

All 56 execution and CHASM fields, including record version and node bytes,
matched before kill, after interruption and after replacement. Frontend,
Matching and Worker PIDs stayed fixed. Resubmitting the same token through
Frontend woke at the first pickup and matched fresh started Describe except
for the inherited state-size estimate exclusion. The existing cancellation,
local expiry, buffered response, completion wake and closed-run checks passed.
Timing includes process reaping. Client-side pending probes do not establish
internal waiter registration or cleanup. The new probe covers abrupt loss,
not a graceful drain or transparent continuation of an open RPC.
