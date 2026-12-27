# History integration after namespace restore

The tested commit `4fdb7324dd26029277902cb2f5fdc4be0d64a076` starts at
`6fab8aeb` and merges `b8f24148` for cron children and delayed completion,
`5dca3f14` for multiple linked markers, and `ad5fbcb9` for single-marker
evidence. All merges were clean. The 18 files changed from that main revision
cover History, evals, workflow selection and notes. Cross-namespace child
work and later SDK changes are separate.

Use `wip/m6-history-combined` for CI. Each manual run below used a separate
`wip/m6-hc-*` ref at the same commit. Namespace runs set `global_restore=true`
plus the named flags. The SDK run used `scenario=application_worker` and
verified 16 Rust client and poller combinations in job 160455676986.
The child run selected `child_cron_handoff` with `iterations=1` and automatic
service selection. Job 160455685805 logged eight passing comparisons.

| Selector | Actions run | Passed |
| --- | --- | --- |
| SDK application worker | 51898342491 | 16/16 |
| Child cron handoff | 51898345175 | 8/8 |
| `delayed_completion` | 51898348025 | 8/8 |
| `delayed_markers` | 51898350547 | 8/8 |
| `stream_commit` | 51898353238 | 8/8 |
| `stream_mixed` | 51898355962 | 8/8 |
| `former_prefix` | 51898358689 | 8/8 |
| `divergent_reset` | 51898361258 | 8/8 |
| `reset_atomic` on PostgreSQL | 51898363615 | 6/6 |
| `reset_atomic` with `reset_mysql` | 51898365963 | 6/6 |
| Full global restore | 51898369032 | 26/28 |
| CI | 51898339808 | 352/352 scenarios |

CI job 160457646168 recorded eight Worker replacements. **Hold this revision.**
Two distinct reverse replication stalls prevented the seventh event from
reaching the original owner within the 90-second comparison window.

* `gap-sender-rust` job 160455766498, artifact 17895041412. Active shard 3
  rejected a former-owner branch at 05:34:43.782 UTC, before the reset.
  Standby reader 4294967299 stopped 47 times on divergent or inherited
  history from 05:34:47.713 through 05:36:19.821. Reset fork
  `c5f28d72-fa43-4d4c-b3ab-3a362348c628` had six events on the original
  owner. The new owner also had termination at version 2, task 1048681.
  Both duplicate reset deliveries and signal replication had succeeded.
  The artifact does not identify the earlier workflow by ID.
* `reset-sender-rust` job 160455766219, artifact 17896316258. Shard 2
  rejected a former-owner reset or continuation from 06:05:10.319 UTC.
  The closed and running reset comparisons passed, then the scheduled reset
  failed on reverse termination. This is a separate guard and regression.

Keep exact histories, duplicate checks and reader assertions. A successful
focused reset run alone does not establish progress past earlier tasks.
