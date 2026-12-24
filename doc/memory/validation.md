# Request validation

`temporal-validation` ports `common/callbacks`, `common/links`, `common/priorities`, `common/enums`
(the defaults) and the request checks of `chasm/lib/workflow`. `temporal-nexus` ports what these need
from `common/nexus`. Clients see the error texts, so they are the same as in Go.

- `temporal_nexus::url::Url` is a port of Go's `net/url`, because the `url` crate normalizes
  differently (punycode, default ports, `127.1`). The check of callback addresses depends on this: use
  `callbacks::validate_address`, never another parser. Whoever connects to a checked URL must make sure
  that the HTTP client goes to the same host.
- Go 1.27 (the version in `go/go.mod`) writes `%2F` for the first slash of a path that starts with two
  slashes and has no authority. The seed of run 51539759772 found it. An older local Go source does not
  have this, so read the pinned version.
- Sizes of messages in limits are Go sizes. Go always writes the key and value of a map entry, also if
  they are empty, and prost does not.
- `.github/workflows/validation.yml` compares both with the Go server on generated requests. The
  generator is `rust/crates/temporal-validation/reference`. The seed is the ID of the run.
- `search_attributes::Translator` bundles the search attribute provider, the aliases and the visibility
  store. `outgoing_events` and `histories::process_internal` are `ProcessOutgoingSearchAttributes` and
  `ProcessInternalRawHistory`; matching and history need them too. Translate only once: neither
  direction is idempotent.

Not ported, or different:

- `callbacks/chasm.rs` stands in for the token functions of the CHASM framework.
- Conversion of links to and from Nexus links (`common/nexus/link_converter.go`).
- The JSON keys of callback tokens are case-sensitive. In Go they are not.

Go skips known protobuf tags carrying an unexpected wire type. For internal
Nexus callbacks this can leave an incomplete CHASM reference, which is a
different InvalidArgument message from corrupt wire data. Keep truncated
fields as errors and check both the envelope and legacy reference formats.
