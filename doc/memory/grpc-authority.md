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

The namespace smoke workflow runs evals/scripts/verify-h2.sh. It fetches
the exact upstream SHA, checks and applies upstream.patch, rejects changes
outside Cargo.toml and src/server.rs, compares Git tree and blob IDs for
all library files, LICENSE, README.md and Cargo.toml, and checks the vendor
root for extra build inputs. The probes include DNS, mixed case, absolute
DNS, IPv4, bracketed IPv6 and ports. The successful upstream Authority
parse always passes through unchanged, before the empty-value exception.
