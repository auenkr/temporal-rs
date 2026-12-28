# Inline identity pick after rollout

If M2 has already resolved `84abe090c` and retained the SQL join and rollout checks, skip this pick. Otherwise apply only `0d284cf2481d6c030a765565c6476706bf516e99` directly after `1070b4e42`. Do not stack both identity commits.

The two-file patch only adds lines. It retains every rollout assertion and the dynamic summary, copies the original four scenario counts before widening the suite, and joins six of the expected 24 inline grants per side to persisted histories. The Go reader is identical to `84abe090c`. Git merged the patch with the P0 and eager fixture tree at `8633f1d2a` without conflicts. Strict trace collection and the checker are untouched. Use the consolidated `history_eager_peers` artifact to verify `history-peers/activity-events.json` on both sides. Source checks only, no new run.
