# Post-drain SQL reconciliation for the bounded SDK soak

Starting at `b86186e22`, reuse `96402bca4` once (local pick `26fb63c31`).
Skip this prerequisite if the shared SQL checker is already present.
Apply `e939aa3e3` and its manual-only cleanup together. The new count
selection leaves three roots as the default. Only the dedicated soak
workflow sets CANARY_SOAK=true and requires 120 roots.

[Actions 52467564017](https://github.com/auenkr/temporal-rs/actions/runs/52467564017/job/162311172273)
passed at `e939aa3e3822544b1404da7d25f44c49cf42dc92` with a temporary
branch trigger removed after verification.
[Artifact 18121439283](https://github.com/auenkr/temporal-rs/actions/runs/52467564017/artifacts/18121439283)
has digest `sha256:225e82a5695ffa75be9e9fdb9fa5aef6396eb78a71e7bba86c9294511928f452`.

| Arm | Visibility page sizes | Peak open roots | Executions | Current | Histories | SQL visibility |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Go | 100, 100, 100, 60 | 3 | 360 | 240 | 360 | 360 |
| Rust | 100, 100, 100, 60 | 4 | 360 | 240 | 360 | 360 |

Both arms launched one root per second with at most 1 ms dispatch lag.
Both reported three consecutive zero workflow and activity backlog
samples. Each arm's `soak/pages.json` retains the successful public
visibility traversal. The checker verifies namespace, page size, token
continuity, cursor uniqueness, exhaustion and exact ordered equality to
the aggregate. The aggregate must contain each expected run once.
The 50 public rejection controls include lost final pages, wrong request
tokens, extra continuation and duplicated last-page data.

After both launchers stopped their writers, the checker read each database
in a separate read-only repeatable-read transaction. The same plan and
result files connect the cadence ledger to the database checks. Each
initial run continued as new. Only the 120 successors and 120 children
were current in each namespace. Execution state, next event IDs, every
decoded single-branch history event and visibility identity, status and
length matched. See `sql-gggg.txt` and `sql-rrrr.txt` for the 15 SQL
mutation rejections per arm, giving 80 rejection checks overall.

This verifies stopped state and final public visibility pagination.
It does not measure cross-database snapshot atomicity during writes,
partition-level backlog, long histories spanning multiple API pages,
or sustained capacity. Short and live modes were not rerun.
