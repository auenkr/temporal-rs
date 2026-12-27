# Detached heartbeat metadata: source review and isolated probe

Base deacedc6, pinned Go 6f1263af. Prepared only; no runtime evidence.

Go `service/history/workflow/workflow_heartbeat_notification.go` detaches
cancellation and the parent deadline with `context.WithoutCancel`, retaining
context values, and sets a fresh namespace deadline. `common/rpc/grpc.go`
installs `headersInterceptor`; `common/headers/headers.go` copies only selected
incoming values when missing on the outgoing call. It does not forward arbitrary
incoming metadata. Caller fields may be normalized by server interceptors, so
their presence alone is not evidence of propagation.

Rust `temporal-rpc/src/client.rs` uses `propagate_current` and the shared
allowlist in `temporal-common/src/headers.rs`. Two boundaries matter: the
generic `SignalWorkflowExecution` path in `temporal-history/src/handler.rs`
uses `into_inner` without establishing header scope itself, and the notifier
creates a fresh request then uses plain `tokio::spawn`. The latter loses task
locals even when a caller established scope (`headers/scope.rs` tests). A fix
should check both boundaries and use established allowlist propagation before
spawn, not copy the full incoming map or inherit the signal timeout.

The optional `heartbeat_metadata` input adds a capable task in `whn-metadata`
after the 13 controls. A direct signal to History uses only synthetic client
name, version, features and an unrelated sentinel. Matching checks exactly one
expected value for each supported field and zero values for the sentinel.
The overlay emits only field labels and booleans. The direct RPC trace is
discarded. No credentials, principal fields, raw header values or metadata dumps
are used as evidence. Require both markers on each owner, one acknowledged
token, the namespace deadline, two persisted signals and no outbound row.
This tests History to Matching, not public gateway filtering, authentication,
background timer provenance or tracing. Keep separate from rollout probes.

Baseline requested on top of 1eaa4d81. Require both Go markers before building
Rust. Each leg emits four `metadata_check` boolean results even on a mismatch;
missing, repeated or contradictory Matching flags fail. Retain only those flags,
owner status and run identifiers as comparison evidence. No pass implied yet.
