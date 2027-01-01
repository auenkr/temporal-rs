# Matching Cassandra connection controls

Based on `ad7d867a`, Go `6f1263af4e13f70502187053004d4680d582e043`,
`common/persistence/nosql/nosqlplugin/cassandra/gocql/client.go`, gocql
v1.7.0 and Scylla 1.10.0. The schema gate remains.
[Startup](cassandra-startup.md) lists the settings History and Frontend accept.

- Go defaults to two connections per host, not a global limit. Positive
  `maxConns` replaces that target. Control connections are separate. All nine
  regular and both serial settings map case-insensitively; not every level is
  legal for every CQL statement (for example, ANY cannot read the schema).
- `datacenter` filters peers, not just routing preference. For
  `disableInitialHostLookup`, allow only supplied seed addresses. Scylla still
  reads peer metadata and can use token information; unlike Go it cannot skip
  that lookup. Advertised RPC addresses must match resolved seeds. A Docker
  bridge address is not interchangeable with a localhost port forward. Do
  not combine this setting with a DC filter. `allowedAuthenticators`
  replaces gocql's default list of ten. Credentials are sent only if both user
  and password are set. Named address translators are rejected.
- TLS requires `enableHostVerification`. Supply PEM files or standard base64
  PEM data for CA, client cert chain and key; omitted CA uses native roots.
  The driver supplies the node IP to rustls. An explicit `serverName` changes
  the WebPKI identity check, not the TLS SNI sent by the driver. DNS-SNI-based
  proxy routing is not supported. No insecure fallback or hot reload.
- Go's `WriteTimeout` sets a network write deadline for **all** requests,
  including reads (`conn.go`, `SetWriteDeadline`). Matching uses the
  [bounded driver](cassandra-bounded-writes.md) to separate this from the
  post-flush response timer. Connect defaults to 10s; timeout inherits it,
  and writeTimeout inherits timeout unless explicitly positive.

The Actions `leases` job runs `config_test.go` against Cassandra 4.1 via a
disposable mutual-TLS relay on 9142, with cleartext only on the local upstream
leg. It compares schema access, DNS/IP identity, custom roots, client auth,
unavailable RF1/TWO, absent DC and distinct write timeout. The `[cluster]`
job uses plaintext, DC `datacenter1`, three connections, 3s write timeout and LOCAL_ONE/SERIAL
for the real Go and mixed Matching processes. Neither fixture proves
multi-DC failover, exact socket counts under load or stalled socket behavior.
