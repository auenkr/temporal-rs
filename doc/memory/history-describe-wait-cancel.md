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
