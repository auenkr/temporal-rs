Source is hyperium/h2 v0.4.21, commit d1a9b403a6fc180c47e720274ad8f819d5187716.
The MIT license, README, library sources and runtime dependencies are retained.
The upstream workspace, examples, benches and dev dependencies are omitted.

Temporal Go constructs membership://frontend~<resolver> with no path. grpc-go
derives its HTTP/2 authority from that empty endpoint. Treat an empty
authority like an absent one in server.rs for non-CONNECT application/grpc streams. Nonempty
authorities and CONNECT keep upstream validation. The Go worker startup in
the production swap eval exercises this path. Remove the patch once upstream
supports this case and that eval passes without the override.

## Scope and maintenance

The exception runs only after the upstream URI parser rejects a zero-byte
authority on POST with application/grpc and no Host header. The HPACK
decoder still rejects duplicate pseudo-headers. A valid nonempty authority
uses upstream parsing. Other parse failures still produce PROTOCOL_ERROR.
No replacement host is synthesized. Do not use an absent authority as a
trusted tenant, TLS identity, or virtual-host allowlist match. Only one
diagnostic per process is emitted, without request content.

As of this investigation the upstream server parser still passes all present
values through http::uri::Authority. Upstream issue hyperium/h2#487 discusses
empty authorities. A fixed publicClient.hostPort or grpc.WithAuthority can
supply a nonempty authority but changes how existing Go peers are configured
or dial. Tonic interceptors run after the stream reset. This patch is
experimental and affects the workspace dependency graph. Track h2 advisories
and update the pinned source, license and dependency versions together.
Recompare server.rs against the tagged release, rerun the explicit authority
probes and production cold start, and prefer removing this override when a
supported upstream release accepts the Go request.
