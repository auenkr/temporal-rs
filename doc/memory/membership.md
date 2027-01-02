# Membership (TChannel + ringpop)

How a Temporal service finds its peers and decides which host owns a key. Read from source at the versions
pinned in `go/go.mod`: `temporalio/ringpop-go` v0.1.3 (09ed70e), `temporalio/tchannel-go` v1.22.1 (dd07cfa),
`dgryski/go-farm` 3414d57. Paths starting with `swim/`, `hashring/` or `ringpop.go` are in ringpop-go; paths
starting with `tchannel/` are the root of tchannel-go; `go/` is the Temporal submodule.

## TChannel wire format

All integers are big-endian.

- Frame header, 16 bytes: `size:u16` (header included), `type:u8`, reserved `u8`, `id:u32`, 8 reserved bytes.
  Largest frame 65535 bytes, so 65519 of payload (`tchannel/frame.go`).
- Types: init req `01`, init res `02`, call req `03`, call res `04`, call req continue `13`, call res continue
  `14`, ping req `d0`, ping res `d1`, error `ff` (`tchannel/messages.go`).
- Init: `version:u16`=2, `n:u16`, then n pairs of len16 key, len16 value. `host_port` and `process_name` are
  required; `tchannel_language`, `tchannel_language_version`, `tchannel_version` are informative. The client
  sends id 1 and requires the same id and version exactly 2 back; the server rejects versions below 2. The
  whole handshake has 5 s, or the caller's deadline (`tchannel/preinit_connection.go`).
- `host_port` is `0.0.0.0:0` for a channel that does not listen. An empty value or a `:0` suffix means
  ephemeral: the peer is then named by its socket address.
- Call req: `flags:u8` (01 = more fragments), `ttl_ms:u32`, tracing 25 bytes (span, parent, trace: u64 each,
  flags u8), len8 service, `nh:u8` len8/len8 header pairs, checksum, chunks. Call res: flags, `code:u8` (0 ok,
  1 application error), tracing, headers, checksum, chunks. Continue: flags, checksum, chunks.
- Checksum: `type:u8` then 0 bytes for none (0) or 4 for the others: crc32 IEEE (1, Go's default), farmhash (2),
  crc32c (3). It is a running sum over argument bytes, never reset between arguments or fragments. The response
  uses the request's type. Go registers farmhash as a null checksum (`tchannel/checksum.go`), so nothing real
  uses it.
- Chunks: `len:u16` + data. A call has three arguments. Within a fragment each further chunk starts the next
  argument; the first chunk of a continuation continues the current one. When an argument ends with 2 bytes or
  less left in the frame, the next fragment starts with an empty chunk (`tchannel/fragmenting_writer.go`).
- Error: `code:u8`, tracing, len16 message. Codes: timeout 1, cancelled 2, busy 3, declined 4, unexpected 5, bad
  request 6, network 7, protocol ff. A protocol error closes the connection (`tchannel/errors.go`).
- Request headers: `as`=`json`, `cn`=caller's channel name, which Temporal sets to `<service>-ringpop`.
  Responses echo `as`.
- JSON scheme (`tchannel/json/`): arg1 method, arg2 JSON headers (`null` if none), arg3 JSON body, both ending
  in a newline. An application error has code 1 and arg3 `{"type":"error","message":...}`.
- Connections go both ways: an inbound connection is filed under the `host_port` its peer advertised and reused
  for outgoing calls (`tchannel/channel.go`, `tchannel/peer.go`). Temporal enables no health checks or idle sweep.

TLS applies only when dynamic config `system.enableRingpopTLS` is on. It then wraps the whole TCP stream using
the internode client and server configs (`go/common/membership/ringpop/factory.go`).

## SWIM

TChannel service `ringpop`. Endpoints (`swim/handlers.go`, `handlers.go`): `/protocol/join`, `/protocol/ping`,
`/protocol/ping-req`, `/health`, `/admin/{stats,lookup,tick,reap}`, `/admin/gossip{,/start,/stop,/tick}`,
`/admin/member/{join,leave}`, `/admin/healpartition/disco`, `/admin/debug{Set,Clear}` (always an error).

| Message | JSON |
|---|---|
| change | `source, sourceIncarnationNumber, address, incarnationNumber, status, tombstone?, labels?, timestamp` |
| ping, and its response | `changes, checksum, source, sourceIncarnationNumber, app` (`app` empty in the response) |
| ping-req | `source, sourceIncarnationNumber, target, checksum, changes, app` |
| ping-req response | `pingStatus, target, changes` |
| join | `app, source, incarnationNumber, timeout` (ns), `labels?` |
| join response | `app, coordinator, membership, membershipChecksum` |

`timestamp` is unix seconds; Go's zero time is sent as -62135596800. A tombstone travels as status `faulty` with
`tombstone:true`.

- Which gossip wins (`swim/member.go`): higher incarnation; then alive < suspect < faulty < leave < tombstone;
  then the higher signed label checksum. Unknown members are accepted unless tombstoned. News about the local
  member that would win is refuted by a new incarnation (unix ms).
- Label checksum: XOR over labels of fp32(len32 key, key, len32 value, value), read as i32.
- Membership checksum: fp32 of the sorted strings `address+status+incarnation`, plus `#labels<n>` when the label
  checksum is not 0, each followed by `;`, tombstones left out (`swim/memberlist.go`).
- Limits: 10 labels of 32-byte keys and 128-byte values, 100000 members. Incoming labels over the limit are
  dropped but the change is kept.
- Dissemination (`swim/disseminator.go`): each change is sent `15*ceil(log10(pingable+1))` times. A ping receiver
  drops changes that came from the sender; if none are left and checksums differ it returns the full membership
  and starts a join request back to the sender (at most 5 at once).
- Failure detection (`swim/node.go`): one member per period, at least 200 ms apart; ping timeout 1.5 s, then up
  to 3 ping-reqs with 5 s. Exactly 3 errors is inconclusive; otherwise an unreached target becomes suspect.
  Suspect to faulty 5 s, faulty to tombstone 24 h, tombstone to removal 1 min.
- Pings are refused until bootstrap completes; joins are not. A join from another app name or from the node's own
  address is refused.
- Partition healing (`swim/heal_*.go`): every 30 s with probability 3/N, hosts from the bootstrap list that are
  unknown or faulty are sent a join. Members one side calls faulty and the other pingable are first marked
  suspect so that they reincarnate; a later attempt merges the lists. Temporal's list is fixed at bootstrap.
  A host that nobody listed is never healed in; see [cassandra-startup.md](cassandra-startup.md).
- Leaving (`swim/self_evict.go`): the node marks itself faulty and pings up to 40% of pingable members at once.

## Hash ring

`hashring/hashring.go`. Each member has 100 points (`system.ringpopReplicaPoints`) at fp32(address + decimal
index), ordered by (hash, address, index). A key's owner is the first point at or after fp32(key), wrapping. There
is no separator, so `h:1`+`11` and `h:11`+`1` collide; the address breaks the tie. fp32 and fp64 are farmhash
Fingerprint32 (mk variant) and Fingerprint64 (na variant).

## Temporal's layer

`go/common/membership/ringpop/`.

- App name `temporal`, or `temporal-<cluster id>` when the cluster metadata has UseClusterIdMembership.
- Start: prune expired rows, upsert this host in `cluster_membership`, repeat every 10 to 15 s, bootstrap from rows
  with a heartbeat in the last 20 s (5 attempts, 8 to 10 s apart), then set labels. `serviceName` is set last
  because it puts the host in a ring.
- The table holds the membership address; the gRPC port is in the label.
- Labels: `serviceName`, `servicePort`, `draining`, `startAt`/`stopAt` (unix s), `startWin`/`stopWin` (s, capped at
  240). Joins and leaves 15 s or more ahead happen immediately.
- Gradual change: a key switches at `start + (window_ns * (h+1)) >> 32`, h = fp64(key) >> 32.
- Role numbers: all 0, frontend 1, history 2, matching 3, worker 4, internal-frontend 5
  (`go/common/persistence/data_interfaces.go`).
- New clusters set UseClusterIdMembership (`go/temporal/fx.go`), so their app name has the cluster id. A node that
  uses plain `temporal` there gets no usable answer to its joins. The caller must read the id from cluster metadata
  and pass it through `MonitorConfig::app_name`.

## Rust crates

`temporal-tchannel` holds the transport. `temporal-membership` holds SWIM (`src/swim/`), the hash ring, and
`Monitor` and `ServiceResolver`. Storage is behind a trait that M3 implements.

Deliberate differences from Go, none of which changes the wire format:

- A new incarnation is max(now in ms, own + 1, winning gossip + 1), so a clock that runs behind still refutes.
- A pending suspect/faulty/tombstone timer is replaced when the member's incarnation is higher; Go ignores the
  new one.
- The membership checksum is computed when the node is created; Go's is 0 until the first change.
- An inbound connection is registered before the init response is sent. Go does it after, so a call to a peer that
  has just connected can miss the connection and dial the peer instead, which fails if it does not listen.
- Join group size is fixed at 1. Joins are answered as soon as the node exists.
- Successful ping-req deliveries count towards dissemination; Go counts them on failure.
- Invalid JSON gets a bad-request error; Go sends nothing and the caller times out.
- Messages are limited to 64 MiB. Handlers are not cancelled when the TTL ends.
- Resolvers are driven by a watch channel that merges bursts of changes; Go calls listeners synchronously.
- `Monitor::start` returns errors where Go exits the process with `log.Fatal`.
- TLS uses rustls with aws-lc-rs.

Not ported:

- The static hosts monitor (`go/common/membership/static`) and the gRPC resolver (`grpc_resolver.go`): M2.
- Building `MonitorConfig` and the rustls configs from Temporal's YAML and dynamic config: M2.
- The real `cluster_membership` store and the cluster id lookup: M3. Tests use one that calls `psql`.
- Self-evict hooks, protocol timing and memory in `/admin/stats`. `/admin/debug{Set,Clear}` fail as in Go.

## Tests

- `cargo test` (in `ci.yml`): unit tests, Go's monitor tests ported in `tests/monitor.rs`, and `src/golden.rs`, which
  checks `testdata/vectors.jsonl`. The Go libraries generated that file: hashes, ring lookups, membership and label
  checksums, and join/leave schedules.
- `membership-interop.yml`: regenerates the vectors with Go and fails if they differ from the committed file, then
  runs the tests in `tests/interop.rs`, which are `#[ignore]`d elsewhere because they need Go binaries and network
  namespaces. They put Go nodes (`interop/ringnode.go.txt`, built with the pinned ringpop-go) and Rust nodes
  (`examples/ringnode.rs`) in one ring: joins both ways, graceful leave, kill -9, restart, hung nodes, draining,
  gradual change, TLS, more than one frame of members, network partitions, and a real Go `temporal-server`.
- Commits pushed by `lock.yml` do not trigger this workflow; dispatch it with `gh workflow run membership-interop.yml`.
- Go returns ring members in map order: compare them as a set.
- Seen on CI: a graceful leave reaches every node in about 1 s, a crash in about 5 s, and a partition heals in 0.5
  to 18 s, since healing is random.
- Network tests start with `let _limit = limit::seconds(n);` (`temporal-tchannel/tests/limit/`), which ends the test
  process with a message when a test hangs. When a test plays the peer by hand, wait first for the side that can
  report an error: a TChannel test once hung waiting for a frame after the call that should have sent it had failed.

### Gossip reaches the members one after another

`real_server` once failed in run 51517108804 (job 159228610962): it waited until the frontend listed the
new Rust node, then compared the Rust node's view with that of the *history* host, which had not received
the gossip yet (three members instead of four). The comparison is still exact, but now waits up to 60 s for
the host that it asks. A condition seen on one member says nothing about the others.
