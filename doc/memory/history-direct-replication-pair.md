# Isolated direct History replication evidence

Branch `t3/history-direct-replication-pair` from `2c81a2736`. Actions
`52170507268` passed on the first run at `cdeadac9a74d7a14f99df830b6ef13be60976443`
with Go `6f1263af4e13f70502187053004d4680d582e043`. This addresses the two
replication entries of `88140edce` on one revision, not two extra methods
for the earlier 59-method measurement. Neither setup is the HANDOFF window.

| Job | Artifact | Active-owner observations per implementation |
| --- | --- | --- |
| State pair `161324307071` | `18000985905` | ReplicateWorkflowState: 4 OK of 14 |
| Reapply Go `161324306752`, Rust `161324307129` | `17999897690`, `18001055645` | ReapplyEvents: 3 OK of 4 |
| Evidence `161327875814` | `18000416921` | `isolated-replication/calls.json`, paired OK indices and raw rows |

Run `history-direct-replication.yml` once on the desired revision. The two
reusable workflows retain separate PostgreSQL databases, configs and service
lifecycles. The verifier consumes this run's artifacts only, checks both
revision pins, the 79-method proto, service roles, listener and ordered codes,
and pairs exact successful rows. The original assertions still gate the jobs;
do not claim exact error-message pairs for run-specific or transition-dependent
text. The standard HANDOFF/SYNC/PEERS checker and totals are unchanged.

* State uses the single-cluster global-namespace template to enable NDC on
  both sides. The pre/post process and listener proof brackets the scenario.
  Legacy no-op and advanced closed snapshot each run twice. Preserve typed
  gap and stale failures, malformed and missing inputs, persisted queue and
  local history checks, and the unrelated running execution comparison.
* Reapply uses the two-cluster global harness, transition history disabled,
  isolated active History and Go Frontend plus combined Go Worker/Matching.
  Verify actual commands and port 7234 socket ownership before and after
  phase zero. Only that phase contributes structured rows: missing target,
  local event, double remote event and warm replay. The fresh Go successor
  still checks unchanged state on takeover and one more committed signal on
  redelivery. Its four calls never count as Rust evidence.

## Integrated verification

[Actions 52349686625](https://github.com/auenkr/temporal-rs/actions/runs/52349686625) passed all four jobs at 6a907b79e5bcbb69e213d402883d63d43d6ba495. Snapshot job 161913856383 produced artifact 18072398047. Go and Rust reapply jobs 161913856868 and 161913857016 produced 18071109811 and 18071753581. Evidence job 161916839031 paired four successful ReplicateWorkflowState calls among 14 per owner and three successful ReapplyEvents calls among four per active owner. The other calls exercised expected errors. Artifact 18073441307 contains isolated-replication/calls.json. This supplemental comparison excludes successor calls and does not change HANDOFF inventory totals.
