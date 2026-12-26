# Delayed completion with multiple markers

Run `namespace-smoke.yml` with `global_restore=true` and `delayed_markers=true`.
The test-only control `c66b04ad` used the single-marker runtime from `7e8625ba`.
In 51889547220 both Go controls passed (160427515532 and 160427515612).
All six cases involving Rust failed before disconnect. Jobs 160427515606
and 160427515584 showed a missing completion fork with the reverse receiver
rejecting the former-owner conflict. Other cases reported a history mismatch.

On `75c2fd1b`, 51890332728 passed 8/8 warm and cold combinations. The
single-marker selector `delayed_completion` passed 8/8 in 51890335835.
The losing source had ten events. Markers 7, 8 and 9 in order reference
workflow task completion 6, followed by workflow completion 10. Both clusters
showed the winner `5@2,7@11` and retained tip `10@2`. The comparison checks
full current histories and retained branch tips. It does not fetch every
losing event via Admin.

| Reverse sender to receiver | Restart job | Persisted / wire before disconnect | Later same-shard task |
| --- | --- | --- | --- |
| Go to Go | 160430024833 | 1048592 / 1048592 | 1048618 |
| Go to Rust | 160430024452 | 1048583 / 1048591 | 1048618 |
| Rust to Go | 160430024783 | 1048592 / 1048592 | 1048617 |
| Rust to Rust | 160430024752 | 1048582 / 1048592 | 1048617 |

All four replacement streams retried 1048594 after receiver restart and
reached persisted and wire 1048626 with seven unchanged current events,
two signals and zero duplicates. These cursor values are observations from
this run. The test requires progress beyond the later task.

The supported closing batch contains one or more consecutive linked markers
and a terminal completion without a successor. Replay requires a unique
retained range with matching version and end. Wrong links, versions, zero
task IDs, gaps, mixed signal commands and successors remain guarded. The
live fixture exercises one and three markers. It does not establish support
for arbitrary command batches.

CI 51890329610 passed with 352 scenario passes and eight Rust Worker
replacements in job 160431814091. All three runs on `75c2fd1b` passed
on attempt one. The optional SDK grid ran separately on the parent
integration `7e8625ba`.
