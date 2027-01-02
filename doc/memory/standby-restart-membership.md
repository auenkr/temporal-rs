# Standby restart in the isolated PostgreSQL evals

In Actions 53261092135 attempt 1, live markers passed with Rust History
on both clusters. The standby-only placement published four markers, then
pinned Go Frontend fetched loopback ports 7933, 7934 and 7935 at
07:18:13.435 UTC. Ringpop failed after 77.057s. History readiness
53263646138 attempt 1 passed standby-go but standby-receiver fetched the
same ports plus 7939 at 07:32:18.304 UTC, failed after 66.063s and left
bootstrap-pair skipped. Both failures ended in frontend readiness errors
on 8233. The failed join is visible in the standby-go.log artifacts.

The fixture stops the full standby, then launches Frontend and waits
for readiness before starting other services. Go at
6f1263af4e13f70502187053004d4680d582e043 queries recent heartbeats
across roles in common/membership/ringpop/monitor.go. Its 20-second
lookback can still include stopped services. The membership record's
expiry timestamp is a different deadline.

Before a restart, awaitStandbySeedExpiry polls global_standby once per
second for non-self rows inside that lookback. The frontend reuses
127.0.0.1:7933. A 30-second bound and five-second query deadlines keep
persistent peers and SQL failures visible. There are no membership writes
or forced deletes. Initial startup, frontend readiness deadlines and
replication and marker assertions are unchanged. Scope is the two native
standby restarts with NATIVE_STANDBY, the migration handoff waves and
ordinary or cancellation marker reconnects. Recheck the address and
lookback if the loopback fixture or Go pin changes.

## Actions evidence

The eval-only range from 58960e410cbeb1bcd4de0f4abb5f7cc8ba81d386
through 86df9fe03bf6258f57e86aa2ce498572e454ac50 passed readiness
53273821165. Both paired orders and both native lanes passed. Standby-go
waited 10.37s and 15.53s, standby-receiver 19.70s and 18.67s. Both
retained the source checkpoint and history after the second restart.

The same eval files on a8c1397684d8d720671eb41172d69f6579109f2e passed
53273853805 with History pinned to the base. Standby-only waited 33ms,
2.11s and 16.55s. Both-cluster Rust History waited 26ms, 2.10s and
16.49s. Each verified 16 progress cases, eight cancellations, four
Rust and four Go marker successes, durable ACKs, cleared markers and
identical local history. This did not exercise queued primary cancellation
or force a persistent live peer to trigger the readiness timeout.

History readiness always skips bootstrap-pair because it leaves
frontend_bootstrap unset. Separate workflow 53276684476 at
4f3a52252741eaaac5e297dbc2528ac46f6d65fd enabled that input. Both
frontend traces and the dependent bootstrap-pair comparison passed.
The two extra CI branches add only their scoped workflow to the tested
eval tree. No frozen Batch 19 branch or run was changed.
