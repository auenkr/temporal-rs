# History and Frontend startup on Cassandra

Pinned Go `6f1263af4e13f70502187053004d4680d582e043`, gocql 1.7.0, the
vendored Scylla driver 1.10.0. Builds on the store and ring evidence in
[the execution handoff](cassandra-execution-handoff.md).

An ordinary `temporal-server` build now starts History or Frontend on a
Cassandra main store. The `cassandra-certification` feature and
`TEMPORAL_CASSANDRA_CERT` are gone. Default stores and settings are unchanged.
Only the startup guard was widened, and only as far as the table says.

Passing runs. Rust sources and workflows are the same in all three commits; only
evals changed between them.

| Run | Commit | What |
| --- | --- | --- |
| [53181447466](https://github.com/auenkr/temporal-rs/actions/runs/53181447466) | 30feeb8ec2dac87d7de90aa66dff3d1c70ce4ee1 | `cassandra-startup.yml`: format, clippy, unit tests, recovery, secured |
| [53181111756](https://github.com/auenkr/temporal-rs/actions/runs/53181111756) | 661b606f882de4831972ac57455e5b35b9e9abbe | three nodes, two lost while no History runs |
| [53181114985](https://github.com/auenkr/temporal-rs/actions/runs/53181114985) | 661b606f882de4831972ac57455e5b35b9e9abbe | three nodes, two lost under a live History, owners killed |
| [53176745521](https://github.com/auenkr/temporal-rs/actions/runs/53176745521) | 1e2f4f6466e650975a272461b31d30dd86fdd52f | single-node stores and History |
| [53176739174](https://github.com/auenkr/temporal-rs/actions/runs/53176739174) | 1e2f4f6466e650975a272461b31d30dd86fdd52f | Matching stores and Matching cluster |
| [53176742276](https://github.com/auenkr/temporal-rs/actions/runs/53176742276) | 1e2f4f6466e650975a272461b31d30dd86fdd52f | transport deadlines |

Runs after statement reuse and client retries, all on
d187cb434b9c8e2bff37b1e547580fce099c88a9: see "Statement reuse" and "Starting servers right after an outage".

| Run | What |
| --- | --- |
| [53189271264](https://github.com/auenkr/temporal-rs/actions/runs/53189271264) | `cassandra-startup.yml` |
| [53189271249](https://github.com/auenkr/temporal-rs/actions/runs/53189271249) | `cassandra-restart.yml`, 8 combinations |
| [53189271213](https://github.com/auenkr/temporal-rs/actions/runs/53189271213) | `cassandra-prepared.yml`, statements and latency |
| [53189273633](https://github.com/auenkr/temporal-rs/actions/runs/53189273633), [53189277045](https://github.com/auenkr/temporal-rs/actions/runs/53189277045), [53189280082](https://github.com/auenkr/temporal-rs/actions/runs/53189280082), [53189270434](https://github.com/auenkr/temporal-rs/actions/runs/53189270434) | `matching-cassandra-cluster.yml` with History on one node, on three, with replicas lost in flight, and metadata only |
| [53189286748](https://github.com/auenkr/temporal-rs/actions/runs/53189286748), [53189283271](https://github.com/auenkr/temporal-rs/actions/runs/53189283271) | Matching stores and cluster, transport deadlines |

Runs with combined processes and History's client retries, all on
9f254507598d5af999e864e84f42172578a71e3c: see "Several services in a process" and "History's clients".

| Run | What |
| --- | --- |
| [53197177823](https://github.com/auenkr/temporal-rs/actions/runs/53197177823) | `cassandra-combined.yml`: format, clippy and tests of client, History and server; 5 exchanges, 4 joins |
| [53197177754](https://github.com/auenkr/temporal-rs/actions/runs/53197177754), [53197177827](https://github.com/auenkr/temporal-rs/actions/runs/53197177827), [53197177809](https://github.com/auenkr/temporal-rs/actions/runs/53197177809) | `cassandra-startup.yml`, `cassandra-restart.yml`, `cassandra-prepared.yml` |
| [53197219072](https://github.com/auenkr/temporal-rs/actions/runs/53197219072), [53197231208](https://github.com/auenkr/temporal-rs/actions/runs/53197231208), [53197242127](https://github.com/auenkr/temporal-rs/actions/runs/53197242127) | `matching-cassandra-cluster.yml` with History on one node, on three, with replicas lost in flight |

Runs with the three-node exchange, lost replies of Matching and the scoped
Worker: see "Combined processes on a ring", "Lost replies of Matching" and
"Worker". The first two rows are on bcda6bfcb993c16b9595683796359c8d5c5e43ef;
the last one is on a39b7cc2d9956f35295c9bfd83e29bffd4dd2268,
which differs only in `evals/config/cassandra-worker.yaml`.

| Run | What |
| --- | --- |
| [53213555122](https://github.com/auenkr/temporal-rs/actions/runs/53213555122) | `cassandra-worker-ring.yml`: format, clippy with `worker-batch`, guard tests with and without it, 12 comparisons |
| [53213555210](https://github.com/auenkr/temporal-rs/actions/runs/53213555210), [53213555194](https://github.com/auenkr/temporal-rs/actions/runs/53213555194), [53213555354](https://github.com/auenkr/temporal-rs/actions/runs/53213555354), [53213555080](https://github.com/auenkr/temporal-rs/actions/runs/53213555080) | `cassandra-combined.yml`, `cassandra-startup.yml`, `cassandra-restart.yml`, `cassandra-prepared.yml` |
| [53208950534](https://github.com/auenkr/temporal-rs/actions/runs/53208950534), [53208953640](https://github.com/auenkr/temporal-rs/actions/runs/53208953640), [53208957369](https://github.com/auenkr/temporal-rs/actions/runs/53208957369), [53208960508](https://github.com/auenkr/temporal-rs/actions/runs/53208960508) | `matching-cassandra-cluster.yml` with History on one node, on three, with replicas lost in flight; `history-archival.yml` |

Runs with namespace deletion and paused schedules, all on
74d75daf3942269aec275d24c53094eebb545da9, which has main at 5e5ea49fb: see
"Namespace deletion" and "Pausing schedules".

| Run | What |
| --- | --- |
| [53248710483](https://github.com/auenkr/temporal-rs/actions/runs/53248710483) | `cassandra-worker-ring.yml`: checks, build, 24 comparisons: ring, lost replies, Worker, schedules, deletion |
| [53248713666](https://github.com/auenkr/temporal-rs/actions/runs/53248713666), [53248716685](https://github.com/auenkr/temporal-rs/actions/runs/53248716685), [53248719618](https://github.com/auenkr/temporal-rs/actions/runs/53248719618), [53248722370](https://github.com/auenkr/temporal-rs/actions/runs/53248722370) | `cassandra-combined.yml`, `cassandra-startup.yml`, `cassandra-restart.yml`, `cassandra-prepared.yml` |
| [53248725022](https://github.com/auenkr/temporal-rs/actions/runs/53248725022), [53248727966](https://github.com/auenkr/temporal-rs/actions/runs/53248727966), [53248730527](https://github.com/auenkr/temporal-rs/actions/runs/53248730527) | `matching-cassandra-cluster.yml` with History on one node, on three, with replicas lost in flight |

## What starts

`reject_unverified` in `rust/crates/temporal-server/src/startup/persistence.rs`
decides, before any connection is made.

| Setting | With History or Frontend | Matching alone |
| --- | --- | --- |
| Services in the process | History; Frontend; History and Matching; all three; a scoped Worker alone, see "Worker" | Matching |
| Visibility | postgres12, postgres12_pgx | not restricted here |
| Secondary visibility | refused | not restricted here |
| `enableGlobalNamespace` | refused | not restricted here |
| Consistency | LOCAL_QUORUM with LOCAL_SERIAL, or unset | as the driver |
| `disableInitialHostLookup` | refused | allowed |
| Hosts, port, keyspace, shard count, `maxConns`, timeouts, datacenter | allowed | allowed |
| Password authentication, `allowedAuthenticators` | allowed | allowed |
| TLS with host verification | allowed | allowed |
| TLS without host verification, named address translator | refused | refused |

The guard's message starts with `not verified in the Rust server: Cassandra
with`. Frontend with only one of History and Matching is refused. Ordinary
builds refuse Worker earlier, as `not implemented in the Rust server: worker`; internal
frontend is refused by the guard. Run these services with Go.

To widen the table, extend `cassandra_startup_test.go` first, then the guard,
its unit test and this file together.

## Lost replies

`driver_error` in `temporal-matching-cassandra/src/lib.rs` follows Go's
`ConvertError`. No response in time, a request timeout and a Cassandra write
timeout are `Timeout`. Overloaded is `ResourceExhausted`. An Invalid error about
the disk usage threshold is `PersistenceStorageLimit`. The rest, including read
timeouts and broken connections, is `Unavailable`. Appending history turns a
timeout into `AppendHistoryTimeout`.

The distinction matters because the persistence managers repeat `Unavailable`
by themselves. Earlier a write whose reply was lost was `Unavailable` too. It
was repeated, met its own result, and a committed shard update was reported
as lost ownership. Now the caller sees DeadlineExceeded, History takes the
shard again with a higher range, reloads, and recognizes the request ID when
the client repeats the call.

A connection that breaks with a write in flight still gives `Unavailable` and
an automatic retry, as in Go. Condition failures after such a retry can come
from the caller's own first write.

## Archetypes

Current-row keys follow Go: 0 and the workflow archetype use the fixed
current run ID, other archetypes the ID as a 128-bit UUID. Standalone activities
need this. Rust refused them before.

## Evidence

`.github/workflows/cassandra-startup.yml` has no shared state. Each job has its
own Cassandra 4.1 node and PostgreSQL 16. Owners follow one another.

- `TestCassandraStoreRecovery` runs the Rust and Go stores through a CQL proxy
  that withholds the RESULT of a committed write. Shard update, create and
  history append are each sent once, time out, and give the same outcome when
  repeated on purpose. Each side reads, updates or deletes rows of a custom
  archetype from the other.
- `TestCassandraStartup` runs real processes with 16 shards. History goes
  Rust, Go, Rust and, in the other order, Go, Rust, Go, with Frontend and
  Matching of the first implementation. Across these exchanges: activity
  retry, held activity, timer, child, external signal and cancel, duplicate start,
  standalone activity, signal, continue-as-new, reset, terminate, visibility
  listing and deletion. Both orders must leave the same multiset of event types
  (workflow task events left out).
- `recovery` mode also loses the reply to a live signal batch. The batch is
  sent once, the RPC returns DeadlineExceeded, the range rises, and the
  repeated request writes nothing and leaves one signal event.
- `secured` mode uses password authentication, an authenticator allowlist, a
  datacenter, `maxConns` 4, postgres12_pgx and a mutual-TLS relay. It first
  checks nine refusals, including a wrong password.

In the proxy test, count shard updates by `SET shard = ?`. Asserting ownership
is an UPDATE of `range_id` as well, in both implementations.

## Starting servers right after an outage

Go and Rust find the cluster through `cluster_membership` rows with a heartbeat
in the last 20 s. Heartbeats are 10 to 15 s apart and fail without a quorum.
A server started as soon as the quorum is back can find only itself. It then
starts a ring of its own, and Frontend answers
`Not enough hosts to serve the request`.

`TestCassandraRestart` replaces History on a three-node ring that lost two
nodes, with Go and Rust as survivors and as replacement. All combinations behave
like Go alone:

| Replacement started | Result |
| --- | --- |
| after fresh heartbeats of the survivors | joins; serves after 1 to 10 s |
| before, and a survivor found the old History when it started | rings merge by themselves, seen 2 to 31 s after the quorum |
| before, and no survivor had found it | still apart after 80 s; served 1 s after it was started again |

Ringpop heals only through the hosts that a server found when it started, every
30 s. So it depends on the order in which servers once started whether a
split ends. The split replacement reports SERVING on its health
service all the time, in Go too. Do not use that as the sign that it joined.

**Operators**: after an outage wait until every surviving server has a
`last_heartbeat` newer than the return of the quorum (up to 14.5 s here), then start
replacements. If a replacement started earlier and is not found, start it again.

With a Go Frontend the first call can take 6 to 10 s even after fresh
heartbeats, with Go as replacement too. It kept answering with an old
`connection refused`, which fits gRPC's growing reconnect backoff. Rust Frontend took about 1 s.

### The Rust-only part: no retries

Go wraps the History and Matching clients of its services
(`common/resource/fx.go`): two attempts, and polls for up to a minute. Rust
Frontend and Worker used the clients without that, so a single poll failed
where Go's waits for the new host. `Shared::history` and
`Shared::matching` now retry with Go's policies. As in Go, `raw_matching` and
`clients.history()` do not, for Matching itself and the transfer and timer queues.
`startupPollWaits` in `cassandra_startup_test.go` polls while no Matching runs,
through both Frontends. Startup and readiness checks did not change.

## History's clients

Go gives History both kinds of clients, and Rust now uses the same ones:

| Client | Used for |
| --- | --- |
| raw | workflow and activity tasks of the transfer queue, its calls to other Histories, activity retries of the timer queue, sticky queries, heartbeats of workflow tasks |
| retrying | queries to the normal queue, tasks of updates and multi-operations, reset and options checks, eager dispatch grants, outbound queue, standalone activities, limiters, schedules |

- Policies are Go's: two attempts, after 50 ms (History), 1 s (Matching) and
  200 ms (Frontend), and only after errors that `is_client_transient` accepts.
- Queries, updates and multi-operations pass on the time that their caller has
  left. If the wait would pass it, the error of the first attempt returns at once.
- DeadlineExceeded is not repeated, because the outcome is unknown. Grants never
  are, and take at most 1 s.
- A repeated workflow task can reach Matching twice. `repeatedTasks` adds one
  three times to each implementation: one starts, the history has one start.
- Unit test: `repeats_within_the_time_of_the_caller` in `temporal-client`. No
  live test loses a reply between History and Matching.

## Several services in a process

`cassandra_combined_test.go`, one Cassandra node, PostgreSQL visibility. Ready
means that a workflow started and completed through Frontend. Health and
startup checks did not change.

`TestCassandraCombined` replaces all servers twice while the workflows of
`startupScenario` are open, then repeats it with Go alone. Event types of every
run must be equal. Time until a workflow completed:

| First | Second | First, each start | Second |
| --- | --- | --- | --- |
| Rust, three in one | the same | 1.3, 1.1 s | 1.2 s |
| Rust, three in one | Go, three in one | 1.2, 1.1 s | 1.1 s |
| Go, three in one | Rust, three in one | 1.2, 1.1 s | 1.1 s |
| Rust, three in one | Go, one each | 1.2, 1.1 s | 3.1 s |
| Rust History and Matching, Go Frontend | Go History and Matching, Rust Frontend | 2.2, 2.1 s | 2.1 s |

Go alone took 1.1 to 2.0 s.

`TestCassandraCombinedJoins` replaces one process while the others stay, after
fresh heartbeats of those. Each service of the new process found them:

| Old | New | History and Matching join Frontend | Frontend (old version) joins them | All three join Go's Worker |
| --- | --- | --- | --- | --- |
| Go | Go | 2.1 s | 2.1 s | 2.1 s |
| Go | Rust | 7.3 s | 2.1 s | 2.1 s |
| Rust | Go | 2.1 s | 2.1 s | 2.1 s |
| Rust | Rust | 2.1 s | 2.1 s | 2.1 s |

The 7.3 s is one sample with a surviving Go Frontend, which was seen to take 6
to 10 s before, with Go as replacement too. At the end Go's Worker deletes a
namespace with its system workflow, on Go and on Rust.

Until 9f2545075 `startupScenario` read the last run of the parent twice, so
earlier runs did not compare its first run. The SDK's `GetRunID` changes after
`Get`.

## Combined processes on a ring

`TestCassandraCombinedRing` runs Frontend, History and Matching in one process
on three nodes with replication factor 3.

1. The old process exits. The test waits for the exit and sees all six ports
   refuse connections. Then two nodes are killed and come back, and the
   replacement starts.
2. Two nodes are killed again while the replacement runs. Starts fail with
   `shard status unknown` from Go and Rust. The same request is repeated after
   the quorum is back. It starts one run, and the process never restarts.
3. The replacement exits, and the old version takes over again.

An activity, a timer, a standalone activity and a continued workflow stay open
across this. All runs leave the same sorted events, without those of workflow
tasks, as Go in one process without an outage.

| Old | Replacement | Replacement completes a workflow after | After the quorum returns to it | Old version again |
| --- | --- | --- | --- | --- |
| Go | Go | 2.3 s | 1.2 s | 1.2 s |
| Go | Rust | 2.5 s | 4.1 s | 1.3 s |
| Rust | Go | 2.3 s | 2.8 s | 1.2 s |
| Rust | Rust | 3.4 s | 6.5 s | 1.3 s |

One sample each. An earlier run had 1.1 to 1.2 s in the fourth column for all
four, so the differences say nothing about the versions.

## Lost replies of Matching

`TestCassandraLostMatchingReply` puts a gRPC relay between History and
Matching. Members advertise their own port, so changing `MATCHING_GRPC_PORT`
of History does not redirect it. Instead Matching binds 127.0.0.1 and
advertises `broadcastAddress` 127.0.0.2, where the relay listens. The relay
lets Matching answer, then cuts the connection of History.

| Lost reply for | Requests of Go's History | Of Rust's | Worker sees |
| --- | --- | --- | --- |
| first workflow task, nobody polls yet | 2 | 2 | one task |
| activity task, nobody polls yet | 2 | 2 | one task |
| task of an update, worker polls | 2 | 2 | one task; the update returns after 0.8 to 1.0 s |
| activity that is running already | 2 | 1 | one task |

All four combinations of History and Matching leave exactly the same ordered
events. The last row is a difference: `prepare_activity_transfer` drops the
transfer task of an activity that has started. Go sends it again, and Matching
drops it when History says that it has started. Kept, because the task was
delivered. If a workflow task was finished already, Go does not repeat it
either.

## Worker

Most of the Worker is missing in Rust. Ordinary builds only accept the isolated
profile of [worker.md](worker.md), and never on Cassandra. On Cassandra the guard
lets a Worker start if it is alone in its process,
the other settings are those that History needs, and its `TEMPORAL_WORKER_*`
variables are exactly one of these sets (`is_scoped` in `services/worker.rs`):

| Build | Variables | Runs |
| --- | --- | --- |
| `worker-batch` | `TEMPORAL_WORKER_BATCH_NAMESPACE`, optionally `TEMPORAL_WORKER_BATCH_PAGE_SIZE` | batcher and workflow-based scheduler of one namespace |
| `eval-live-reclaim` | `TEMPORAL_WORKER_RECLAIM_EVAL` | deletion of one disposable namespace, see below |

The other global parts, scanners and replication stay refused.

`TestCassandraWorker` lets three Workers follow one another: Go, Rust, Go and
Go alone with the other services in Go; Rust, Go, Rust and Rust alone with them
in Rust. Before each one starts, a signal and a termination batch are started
without a Worker. The next one finishes both in about 1 s, and every task of
them carries its identity. A schedule of every 5 s runs throughout, with actions
due while there is no Worker. In the end there are 15 actions, exactly 5 s apart.

## Namespace deletion

`TestCassandraNamespaceDeletion` deletes a namespace with 21 runs on three nodes
with replication factor 3. The workflows run in `temporal-system`, on a task
queue that only this namespace has. Another namespace has the same workflow IDs.

The Rust side is the existing `eval-live-reclaim` fixture
(`services/worker/live_reclaim.rs`), now with Cassandra as well. It needs
`GITHUB_ACTIONS=true`, 127.0.0.1:9042 without user or TLS, the keyspace
`temporal_worker_eval`, and a namespace `evals-…` whose ID matches. The test
checks that these are refused: an ordinary build, another Worker part beside it,
another ID, another name, and `temporal-system`.

1. The parent workflow is queued. Nothing happens without a Worker.
2. The first Worker is killed (SIGKILL) after it deleted a run, before the
   heartbeat for it.
3. Two nodes are killed and come back. The page is queued again as attempt 2.
4. The second Worker takes the queued attempt and deletes the rest.
5. Two nodes are killed again while it waits to remove the namespace itself. The
   time passes, the namespace is still there and the Worker lives.
6. The nodes come back, and the same process removes the namespace.

| Other services | Workers | Completes a workflow after the first loss | Second Worker deletes the rest after | Namespace removed after the second loss | Requests |
| --- | --- | --- | --- | --- | --- |
| Go | Go, Go | 0.1 s | 2.1 s | 0.0 s | 21 of 21 |
| Go | Go, Rust | 0.1 s | 2.0 s | 0.0 s | 21 of 21 |
| Go | Rust, Go | 0.1 s | 2.1 s | 0.0 s | 21 of 21 |
| Go | Rust, Rust | 0.1 s | 2.1 s | 0.0 s | 21 of 21 |
| Rust | Go, Go | 0.1 s | 2.1 s | 0.0 s | 21 of 21 |
| Rust | Go, Rust | 0.1 s | 3.1 s | 0.1 s | 21 of 21 |
| Rust | Rust, Go | 0.1 s | 2.1 s | 0.0 s | 21 of 21 |
| Rust | Rust, Rust | 0.1 s | 2.1 s | 0.0 s | 21 of 21 |

If the last Worker, of Go, starts right after the second outage, it may find no
fresh heartbeat but its own. It then never reaches Frontend and exits after a
minute, as in "Starting servers right after an outage". This happened once, so
the test waits for fresh heartbeats there too.

One sample each. The times after a loss are counted from when the ring script
returns, which waits for the nodes itself, so they are no recovery times.

In all eight, each run was requested once and no row of the namespace is left in
Cassandra or in visibility. The rows of the other namespace are byte for byte the
same, and one of its workflows still takes a signal. The sorted events, without
workflow tasks and timers, equal those of a deletion by Go alone without an
interruption. The result counts 20 deletions instead of 21, with Go too: the
killed Worker never reported its last one.

If the reply to the removal of the namespace is lost, the next attempt finds
it gone. `Target::is_removed` takes that as done, and finishes the Cassandra ID
index if only that is left. No test loses exactly this reply.

What this does not show:

- The public `DeleteNamespace` starts its workflow on `default-worker-tq`, which
  all system workflows share. The test starts the same workflow on its own queue.
- If History does not find a run, Go deletes its visibility record. Rust
  retries. The test therefore waits for visibility before the second Worker.
- If marking or renaming the namespace commits without being recorded, the
  fixture refuses the repeated attempt. No outage was placed there.

## Pausing schedules

`evals/config/cassandra-worker.yaml` no longer changes
`history.enableCHASMSchedulerRouting`. `TestCassandraSchedulePause` uses the
defaults throughout: History runs the schedule, and no Worker is involved. It is
paused after 2 actions, makes none for 15 s before and after Frontend, History
and Matching are replaced, and goes on after that. All four combinations of Go
and Rust pass.

Rust's scheduler in History has two gaps. Neither depends on the store. They are
not fixed here. The tests assert them, so they fail once a gap is closed:

| Call | Go | Rust |
| --- | --- | --- |
| Pause or change a schedule that is a workflow, default routing | History says NotFound for the placeholder, Frontend sends the signal to the workflow | `Unavailable: schedule is a sentinel; please retry after sentinel expires` (`temporal-history/src/engine/scheduler.rs`), so Frontend never asks the workflow |
| Create a schedule with any `jitter`, even zero. Go's SDK always sends one | accepted | `Unimplemented: unsupported scheduler creation options` (`temporal-history/src/handler/scheduler.rs`) |

`TestCassandraWorker` needs schedules that are workflows, so it turns
`history.enableCHASMSchedulerCreation` off. With Rust's History it checks the
first error, then signals the workflow directly.

## Statement reuse

`Prepared` in `temporal-matching-cassandra/src/prepared.rs` wraps the driver's
`CachingSession`. All stores of a factory share up to 1000 statements, gocql's
default.

- If a server forgot a statement, the driver prepares it on that connection and
  sends the request again. This is safe for writes, because the server did not run it.
  Nothing else is sent again. With the reply to the second request lost, an
  update was sent twice, run once, and reported as `Timeout`.
- The driver keeps the ID and types of a statement while it is cached. If they turn
  out wrong (`RepreparedIdChanged`, serialization errors), the cache is emptied.
  The failed call still returns its error; the next one works.
- `TestCassandraPrepared` covers columns added and dropped, a table replaced with
  other types and back, a changed ID, cut connections, a Cassandra restart, lost
  replies to an update and a batch, and a cache of one statement.
- Cassandra keeps prepared statements across a restart, so the restart caused no
  UNPREPARED there. ALTER TABLE does.

`TestCassandraLatency`, 1200 calls each, one at a time, one node on the same
runner; p50 / p95 / p99 in ms. "Before" is 6ecdf529b. "2ms" adds 1 ms each way.

| Network | Call | Rust before | Rust now | Go |
| --- | --- | --- | --- | --- |
| local | create | 1.40 / 2.94 / 4.18 | 0.76 / 1.37 / 2.09 | 1.81 / 2.15 / 2.34 |
| local | read | 0.67 / 1.19 / 1.72 | 0.43 / 0.63 / 0.84 | 1.49 / 1.69 / 1.84 |
| local | append | 0.57 / 1.03 / 1.66 | 0.35 / 0.55 / 0.65 | 1.40 / 1.54 / 1.64 |
| local | assert | 0.90 / 2.02 / 2.99 | 0.69 / 1.15 / 1.72 | 1.75 / 2.01 / 2.16 |
| 2ms | create | 10.02 / 10.28 / 10.41 | 2.90 / 3.03 / 3.11 | 3.96 / 4.09 / 4.24 |
| 2ms | read | 4.96 / 5.12 / 5.24 | 2.56 / 2.66 / 2.70 | 3.62 / 3.73 / 3.81 |
| 2ms | append | 4.85 / 4.97 / 5.03 | 2.48 / 2.56 / 2.61 | 3.54 / 3.62 / 3.69 |
| 2ms | assert | 5.20 / 5.37 / 5.47 | 2.84 / 2.94 / 3.01 | 3.90 / 4.01 / 4.11 |

## Fixture notes

- Cassandra 4.1 puts a warning before the result of the first PREPARE after USE
  (frame flag 0x08). A proxy that reads statement IDs has to skip it.
- Go's Cassandra store dereferences `Checksum`. Give snapshots and mutations one.

## Not covered

- Independent hosts, several datacenters, sustained partitions, a crash
  during Paxos. The three-node runs use one runner.
- Overlapping History owners. Every owner exits before the next one starts.
- Cassandra's own TLS listener. The relay ends TLS.
- Load. Latency was measured for single calls, not for throughput.
- The first use of a statement prepares it on every node. A frozen node can hold
  that up until the response timeout. Later uses do not depend on it. Not tested.
- Rolling upgrades of Cassandra. The changed ID is simulated by the proxy.
- Restarts that replace Frontend or Matching, or several servers, before fresh heartbeats.
- Combined processes that are killed instead of stopped.
- The batcher or scheduler of a Worker on three nodes, during an outage or killed.
- Any two Workers at once.
- Two hosts with the same role at once, so no shard moves between live servers.
- Elasticsearch, MySQL and SQLite visibility, dual visibility, global namespaces
  and replication, other consistency levels, the rest of the Worker in Rust, internal
  frontend, Frontend in a process with only one of the other two.
