# grpc-go membership authority

Go uses a target of the form membership://frontend~<resolver>, which has
an empty endpoint. grpc-go derives :authority from that endpoint. In run
51505778029 an unmodified Go worker failed cold startup with PROTOCOL_ERROR.
Run 51507860660 logged the decoded empty authority and the URI parser's
"empty string" error, then reached the separate gzip negotiation issue.
Run 51507861093 verified ordinary and empty authorities against Go and Rust
and rejection of malformed, duplicate, conflicting Host and non-gRPC empty
values on Rust. Call cluster.CheckAuthorities(address, impl) from evals
against a running gRPC health service. This is separate from gzip support.

The experimental h2 override is isolated in e2cf732. See rust/vendor/h2/TEMPORAL.md
for provenance, upstream alternatives and security boundaries. Do not infer
production frontend coverage from this transport regression.

The override pins the workspace to a vendored h2 0.4.21 (roughly 23,000
source lines). Cargo will not automatically incorporate upstream security
fixes into that copy. Each h2 advisory or upgrade requires comparing the
pinned sources and manifest against upstream, reapplying only the narrow
server-side exception, updating license and provenance, and running both
the negative HPACK probes and the unmodified Go worker cold start. Track
hyperium/h2#487. Drop the override when both checks pass upstream.

The integration includes rust/vendor/h2/upstream.patch for both the manifest
and server parser. A Git comparison against d1a9b403a6fc180c47e720274ad8f819d5187716
found no other changes under src. LICENSE and README.md have identical Git
blob IDs to upstream. The reverse patch applies to the vendored files.
