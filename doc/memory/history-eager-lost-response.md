# Loss of a committed workflow activity grant

`history_eager_owner` tests an original token retained across replacement. This separate `history_eager_lost` fixture keeps every process running. A client interceptor verifies a successful workflow-task completion returned one grant for schedule 5, checks its clock against the persisted transient start, clears the response and returns synthetic Unavailable. The worker sees no response and never uses the token. No workflow-task completion replay or transport retries. This models post-commit loss at the application boundary, not a network fault or an owner crash.

Actions `52176734871`, job `161344426331`, artifact `18002844878`, passed at `b2e60b21a73cbbe030d9c506b1529db67187f0d2` on `ff79cb84c`. PostgreSQL, Go `6f1263af4` then only Rust History with Go peers. No Rust change needed.

- Two attempts: no initial Matching backlog. After the persisted six-second StartToClose deadline, SQL showed unstarted attempt 2 with the exact timeout failure and a three-second backoff. Go scheduled it 3.00181s after the deadline, Rust 3.00161s. Matching stored one task. Attempt 2 returned the original input, persisted its start, completed once and rejected duplicate completion with the exact NotFound. Only its start appears in history, carrying attempt one's timeout as last failure.
- One attempt: terminal StartToClose timeout linked to the first start, MaximumAttemptsReached, no completion or retry delivery.
- All four runs: no additional activity delivery during a seven-second poll, no pending activity row, and 11 events including one activity resolution and a completed workflow. This does not establish indefinite non-delivery.
