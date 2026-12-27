# Combined History activity validation

Validation revision `d4949f7cc052cf4b2c5ec06f78b39217a5282d9e` on
`t3/history-activity-combined-validation` adds only the workflow and runner
to integration `db0e2033ed6291ac0bb9d0c1eae8d7b596f83b96`. It excludes the
start race, live heartbeat, forced completion and oversized payload variants.
Go is pinned to `6f1263af4e13f70502187053004d4680d582e043`.

One job builds both servers, schema tool and eval binary once. Each scenario
starts a fresh all-Go cluster then a Rust-History-only cluster, with separate
workflow and visibility databases for each leg. The runner checks exact SHA,
one successful iteration, four service binaries and the replacement order.
Later scenarios still run after an earlier comparison failure if builds passed.

| Scenario | Go replacements | Candidate replacements | Combined outcome |
| --- | --- | --- | --- |
| `history_activity_admin` | Go, Go | Go, Rust | pending |
| `history_activity_by_id` | Go, Go, Go | Go, Rust, Go | pending |
| `history_activity_terminal` | Go | Go | pending |

Retrieve `Combined History activity validation` by exact head SHA. The
`history-activity-combined` artifact records the run ID, attempt and SHA in
`revision.txt`, plus per-scenario JSON, takeover logs and comparison markdown.
A missing candidate after a baseline failure is untested, not a Rust failure.
The earlier individual passes are not combined results. Run ID and outcome
await central retrieval; standalone Actions metadata was inaccessible here.
