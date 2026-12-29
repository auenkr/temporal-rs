# Retained batch handoff accounting

[Replay 52506102494](https://github.com/auenkr/temporal-rs/actions/runs/52506102494)
**failed strict accounting** on ef752326d. The [diagnostic job](https://github.com/auenkr/temporal-rs/actions/runs/52506102494/job/162440022686)
succeeded and published [artifact 18138342881](https://github.com/auenkr/temporal-rs/actions/runs/52506102494/artifacts/18138342881).
The [strict job](https://github.com/auenkr/temporal-rs/actions/runs/52506102494/job/162440155505)
failed on five arms. All three source runs remain failed.

| Run and source artifact | Worker | Saved | Visible | Retry rows | Reported | Canceled | Strict |
|---|---|---:|---:|---|---:|---:|---|
| [52501088995](https://github.com/auenkr/temporal-rs/actions/runs/52501088995) · 18136297197 | Go → Rust and Rust → Go | 2 | 3 | 2+2+2+2+0 = 8 | 10 | 11 | Both failed |
| [52502555853](https://github.com/auenkr/temporal-rs/actions/runs/52502555853) · 18137926069 | Go → Go and Rust → Rust | 2 | 3 | 2+2+2+2+0 = 8 | 10 | 11 | Both failed |
| [52504373962](https://github.com/auenkr/temporal-rs/actions/runs/52504373962) · 18136798689 | Go → Rust | 2 | 2 | 2+2+2+2+1 = 9 | 11 | 11 | Arm passed |
| Same aligned run | Rust origin | — | — | — | — | — | Incomplete |

Saved is the stopped heartbeat success count. Visible is the stopped
visibility sample. Retry rows come from the adjusted Worker query after
the stop timestamp. The first request must use the saved opaque cursor.
Speculative reads after the checkpoint but before the stop do not count.
Each complete arm had two untouched controls and a matching stopped SQL
summary. The four undercounts reproduce on pinned Go. Saved plus retried
equals reported here. The counts alone cannot establish which target
left the running query or prove a causal rule.

In the aligned Rust-origin arm the poll observed attempt two before a
valid partial checkpoint. Held calls 3, 4 and 5 all named target-9.
Only 3 and 4 had abort records. No stopped sample, replacement manifest
or final ledger was available. The zeros in the invalid poll are not
measurements. The passing aligned arm does not establish symmetry.

## Original three-source replay on bc3741ceb

Use bbfd47be7 and 2519a0b23 on 792c5137e with its unchanged strict
checker. Keep separate from the passing manual canary suite. The temporary
push trigger is excluded. Once registered on the default branch, run
**Retained batch handoff accounting** in Actions with string inputs
`handoff`, `restart` and `aligned` set to the corresponding source run
IDs. The table lists the defaults. All three must have completed and
retain their uniquely named batch archives. No services, database,
submodules or production credentials are required.

The workflow checks run identity, source SHA, archive digest, embedded
revision and Go pin. It publishes `batch-handoff-accounting` for seven
days with counts.md, counts.json, source metadata and strict logs. Inspect
both jobs. An unexpected error or missing archive stops diagnosis. A
known missing after.json stays explicitly incomplete. Any nonpassing arm
fails the separate strict job. Source SQL summaries are retained evidence
only. Do not combine these results with the uninterrupted static chain.

## Five-source replay

On bc3741ceb take 7f3ea1520 (the exact strict checker from bf649e0cc,
skip if present) and a1be750da. Keep this diagnostic isolated from the
manual SDK suite. The workflow still accepts the three original run IDs
and now requires two more sources. It never starts a Worker or database.

The `aligned_rust` default is [52506497103](https://github.com/auenkr/temporal-rs/actions/runs/52506497103)
at eabd29336, artifact 18138072871. It supplies only Rust → Go. Its
retained metadata must match the original Go producer's run, revision,
artifact ID and digest. Hostnames must agree. Replay pairs the fresh
Rust-origin directory with the original Go-origin directory for the
strict comparison and counts that Go arm once under 52504373962. The
first Rust-origin attempt stays incomplete. It encountered a rate limit
before the outage. The second source paced SDK preflight reads.

For query handoffs the retry count is the sum of rows after the stop.
For explicit handoffs the retry count comes from forwarding records
after the stop. Query pages are unavailable by design in that mode.
Stable IDs count workflow/run pairs with the same request ID in both
phases. The strict checker independently derives the UUID for each
forwarded call and validates both exclusions and the outage histories.

The `explicit` default is [52508412346](https://github.com/auenkr/temporal-rs/actions/runs/52508412346)
at ae518e42c, artifact 18139413060. The SDK preflight still selects
eleven targets. The submitted job names workflow and run IDs directly.
Its checkpoint has page zero and an empty token. Neither this 0/3
checkpoint nor the aligned 2/2 checkpoint reproduces the original 2/3
query boundary. Neither clears the original failures.

[Replay 52509806202](https://github.com/auenkr/temporal-rs/actions/runs/52509806202)
at b3b6dcdc added only a temporary trigger. The
[diagnostic job](https://github.com/auenkr/temporal-rs/actions/runs/52509806202/job/162452435365)
passed and published [artifact 18140605240](https://github.com/auenkr/temporal-rs/actions/runs/52509806202/artifacts/18140605240)
with digest `sha256:70ca253e739f5f07a6eb08f8cb9e6be2057cafde8d35f7f3fe3793f1ac2e2715`.
The [strict job](https://github.com/auenkr/temporal-rs/actions/runs/52509806202/job/162452592708)
failed on five of nine distinct arms. Four reported ten successes for
eleven cancellations and one lacked a replacement manifest.

| Both directions | Saved / visible | Forwarded before + after | Held and aborted | Stable repeated IDs | Reported / canceled |
|---|---|---|---|---|---|
| Aligned query | 2 / 2 | 2 + 9 | 1 | — | 11 / 11 |
| Explicit IDs | 0 / 3 | 3 + 11 | 1 | 3 | 11 / 11 |

Each passing arm preserved two exclusions and 14 SQL rows per checked
table. All nine corruption controls passed. One changed the retained Go
digest. In each direction the checker rejected a changed query cursor,
a missing abort, a nonempty explicit checkpoint and a changed request
ID. See controls.txt in the report alongside the five strict logs.
Only retained evidence was read. No fresh service or SQL run was made.
