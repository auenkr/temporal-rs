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

## Reuse on the isolated diagnostic branch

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
