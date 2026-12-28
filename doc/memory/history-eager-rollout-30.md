# Combined selective eager rollout and SQL identities

[Actions 52199727135](https://github.com/auenkr/temporal-rs/actions/runs/52199727135)
passed on attempt 1 at `53d9a002c549c0505b5ebe7f7cf439c2b241576c`.
Job `161418502679`, artifact `18013505261` (`evals`). M2 confirmed this
producer was separate from the standalone comparisons. No second dispatch.

After selective runtime and peer fixtures through `22bc12f73`, use
`1070b4e42` then `0d284cf24` then `53d9a002c`. The last is the clean
application of `87b35e14f` over the SQL join. Take only one copy of the
checker and only one identity pick. Do not stack `84abe090c` with `0d284cf24`.
No new runtime edits. The two evaluation changes preserve each other's checks.

`history_eager_peers` ran each of 30 scenarios once per PostgreSQL target.
Go pin `6f1263af4e13f70502187053004d4680d582e043`. Frontend, Matching and
Worker stayed Go with stable PIDs. Each side showed five distinct History
processes. The baseline restarted Go. The Rust-origin side switched to Go
and back for both pinned and auto-upgrade cases.

| Checked per side | Go | Rust origin |
| --- | ---: | ---: |
| Scenarios passed | 30 | 30 |
| Inline grants | 24 | 24 |
| Inline identities joined to SQL | 6 | 6 |
| Matching starts | 25 | 25 |
| Completions | 49 | 49 |
| Removed before start | 2 | 2 |
| Legacy cross-queue rejections | 2 | 2 |

The retained `history-peers/activity-events.json` has six distinct run IDs
per side. Workflow activity, child workflow and three visibility runs have
schedule/start/completion 5/6/7 and next event 12. Cancellation has 11/12/13
and next event 18. The reader checked contiguous closed history and absence
of pending activity rows. These six are a subset of the 24 grants.

All ten deployment traces per side passed ordered delivery, terminal workflow
task and identity checks. Each rejected all nine checker mutations. Pinned
stayed blue and auto-upgrade switched to green after the simulated change.
Only the expected build polled. This does not establish competing poll behavior,
a real rollout or results on a later integration SHA.
