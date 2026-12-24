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
