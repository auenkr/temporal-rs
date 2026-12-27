# Loss of a committed workflow activity grant

`history_eager_owner` tests an original token retained across replacement. This separate `history_eager_lost` fixture keeps every process running. A client interceptor verifies a successful workflow-task completion returned one grant for schedule 5, checks its clock against the persisted transient start, clears the response and returns synthetic Unavailable. The worker sees no response and never uses the token. No workflow-task completion replay or transport retries. This models post-commit loss at the application boundary, not a network fault or an owner crash.

Actions `52176734871`, job `161344426331`, artifact `18002844878`, passed at `b2e60b21a73cbbe030d9c506b1529db67187f0d2` on `ff79cb84c`. PostgreSQL, Go `6f1263af4` then only Rust History with Go peers. No Rust change needed.

- Two attempts: no initial Matching backlog. After the persisted six-second StartToClose deadline, SQL showed unstarted attempt 2 with the exact timeout failure and a three-second backoff. Go scheduled it 3.00181s after the deadline, Rust 3.00161s. Matching stored one task. Attempt 2 returned the original input, persisted its start, completed once and rejected duplicate completion with the exact NotFound. Only its start appears in history, carrying attempt one's timeout as last failure.
- One attempt: terminal StartToClose timeout linked to the first start, MaximumAttemptsReached, no completion or retry delivery.
- All four runs: no additional activity delivery during a seven-second poll, no pending activity row, and 11 events including one activity resolution and a completed workflow. This does not establish indefinite non-delivery.

## Explicit replay after the drop

Actions `52179589697`, job `161353597651`, artifact `18004023498`, passed at `c5c3acb12991c4a4a4687000a14a49fcd3a8b4cc` on `684be4a54`. This extends the earlier no-replay test. The interceptor discards only the first committed response. The caller then explicitly resubmits the same workflow-task token and commands, with transport retries disabled. The original eager activity token never reaches the worker.

Pinned Go and Rust-only History each rejected five replays with nil response and the full gRPC status matching `NotFound: Workflow task not found.` Both policies replayed before the first deadline (next event 6, one pending activity) and after resolution (next 9, none); the retryable case also replayed in backoff (next 6, one pending). Each replay preserved the complete execution, current pointer, activity rows and ordered history nodes in PostgreSQL. Neither reissued a grant. Attempt 2 completed once through Matching or attempt 1 timed out at the limit, with the same 11-event and seven-second quiet checks. No Rust change needed. This covers sequential replay on a live owner, not concurrent duplicates or replacement.
## Replay after History replacement

`history_eager_lost_swap` passed Actions `52181945993`, job `161361259056`, artifact `18004743560` at `4870f2571e9f65159f05709df2491230d9358c2b` on `2cb9aa3ee`. Both legs switch twice: Go → Rust → Go and Rust → Go → Rust, with two attempts then one. The label describes the initial owner only. Go Frontend, Matching and Worker PIDs stayed fixed. After dropping each committed grant, the test killed History before replay, compared PostgreSQL snapshots while stopped and after recovery, verified the replacement executable and observed started attempt 1 with 14.22–14.54s left on its 25s deadline.

All ten sequential replays (four granted, two in backoff, four resolved) returned no response and exact `NotFound: Workflow task not found.` with unchanged execution, current pointer, activity and history rows. Both replacements delivered only attempt 2 via Matching after three seconds of backoff when allowed, rejecting duplicate completion. Both exhausted cases timed out instead. Every workflow had 11 events, no pending activity and no extra delivery in 26 seconds. No Rust change needed. This tests replacement before expiry, not downtime across expiry, concurrent replays or indefinite non-delivery.

