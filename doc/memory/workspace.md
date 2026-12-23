# Rust workspace

Cargo workspace in `rust/`, with `members = ["crates/*"]`. The toolchain is pinned in
`rust/rust-toolchain.toml`, shared dependency versions are in `[workspace.dependencies]`, and
`Cargo.lock` is committed. Each crate sets `[lints] workspace = true`; `unsafe` is denied.

Create a crate only once it has real content.

| Crate | Content | Go counterpart |
|---|---|---|
| `temporal-proto` | Generated messages, gRPC clients and servers ([protobuf.md](protobuf.md)) | `api/`, `chasm/lib/*/gen`, `go.temporal.io/api` |
| `temporal-server` | The binary: CLI and process wiring | `cmd/server`, `temporal/` |
| `temporal-common`, `temporal-config`, `temporal-dynamicconfig` | M2 | `common/` |
| `temporal-tchannel`, `temporal-membership` | M1 | `tchannel-go`, `ringpop-go`, `common/membership` |
| `temporal-persistence` | M3 | `common/persistence` |
| `temporal-matching`, `temporal-frontend`, `temporal-history`, `temporal-worker` | M4 to M7, planned | `service/*` |

Dependencies point one way: proto, then common, then config, membership and persistence, then the
services, then the server binary. Services call each other through `temporal-proto` clients and must
not depend on each other's crates.

## Server binary

`temporal-server` reproduces `go/cmd/server/main.go`: flags, aliases, environment variables,
messages and exit codes, including the Go `flag` syntax (`-service x`, `--svc=x`). That is why it has
its own parser (`flags.rs`) instead of clap. The text layout of `--help` is not identical to Go's.

- `start` checks its arguments and then exits with code 1 and
  `Unable to start server. Error: not implemented in the Rust server: <services>`. It does not load
  the configuration yet. The evals negative check matches this text.
- A ported service goes into `IMPLEMENTED_SERVICES` in `cli.rs`, and out of the evals negative check.
- `render-config` and `validate-dynamic-config` also exit with a "not implemented" error.
- `SERVER_VERSION` must match `go/common/headers/version_checker.go`; a test checks it.
