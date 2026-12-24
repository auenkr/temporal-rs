Source is hyperium/h2 v0.4.21, commit d1a9b403a6fc180c47e720274ad8f819d5187716.
The MIT license, README, library sources and runtime dependencies are retained.
The upstream workspace, examples, benches and dev dependencies are omitted.

Temporal Go constructs membership://frontend~<resolver> with no path. grpc-go
derives its HTTP/2 authority from that empty endpoint. Treat an empty
authority like an absent one in server.rs for non-CONNECT application/grpc streams. Nonempty
authorities and CONNECT keep upstream validation. The Go worker startup in
the production swap eval exercises this path. Remove the patch once upstream
supports this case and that eval passes without the override.
