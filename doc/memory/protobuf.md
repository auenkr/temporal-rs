# Protobuf

## Sources

`rust/crates/temporal-proto/build.rs` generates everything at build time from pinned files, using
protox (a protobuf compiler in Rust, so no `protoc` is needed), prost and tonic:

| Protos | Location |
|---|---|
| Public API | submodule `rust/third_party/temporal-api` |
| Internal server | `go/proto/internal` |
| CHASM | `go/chasm/lib/*/proto`, with imports relative to `go/` |

Go does not fetch the API `.proto` files. `go/cmd/tools/getproto` extracts descriptors from the
`go.temporal.io/api` module in `go/go.mod` into `proto/api.binpb` (`API_BINPB`). That module is
generated from temporalio/api, which temporalio/api-go pins as its submodule `proto/api`. For
`v1.64.6-0.20261214192202-870a9983c75f` this is temporalio/api
`13ddbfdd06c1d987be9e07c2820150f6500b5655`.

After moving the `go/` submodule, run `.github/scripts/check-api-pin.sh` in CI (every run does).
If it fails, it prints the temporalio/api commit to check out in the submodule.

## Generated code

- Modules follow packages: `temporal_proto::temporal::server::api::historyservice::v1`. The callback
  component's package is `callbacks`, although its directory is `callback`.
- `map` fields are `BTreeMap`, so encoding is deterministic. `bytes` fields are `bytes::Bytes`.
- Messages implement `prost::Name`, so `Any::from_msg` and `Any::to_msg` work with Go's type URLs.
- Server traits have default methods that return `UNIMPLEMENTED`. The compiler therefore does not
  report missing RPCs; list unported ones in [plan.md](plan.md).
- Enum fields are `i32` and keep unknown values, like Go.
- Extensions (`routing`, `api_category`, HTTP annotations) are not in the generated types. They are
  in `temporal_proto::FILE_DESCRIPTOR_SET`; read them with a reflection library such as prost-reflect.
- There is no protobuf JSON support yet. It is needed for the HTTP API (M5) and for blobs with
  `ENCODING_TYPE_JSON`, which `go/common/persistence/serialization/codec.go` still decodes.

## Unknown fields

prost drops unknown fields when decoding; Go keeps them and writes them back. The test
`unknown_fields_are_dropped` records this.

With both implementations built from the same protos there are no unknown fields, so nothing is
lost. Data is lost when Rust decodes, modifies and re-encodes something written by a newer version:

- **Persisted blobs** during a rolling upgrade or after a rollback. A Rust node on version N would
  erase fields that version N+1 added to, for example, `ShardInfo` or task queue metadata.
- **Forwarded requests and responses**, when the frontend or a proxy is older than its peer.

Go does not rely on preservation everywhere:

- `common.DiscardUnknownProto` removes unknown fields from replicated mutable state on purpose
  (`service/history/workflow/mutable_state_impl.go`, `service/history/replication`).
- `StrippedHistoryEvents` are decoded with `DiscardUnknown`.
- `DescribeTaskQueue` passes fields to pre-1.24 peers as unknown fields (`service/matching/handler.go`,
  `service/frontend/workflow_handler.go`). This only matters for peers older than 1.24.0-m3.

Approach. Step 3 is implemented for persisted messages, see
[persistence.md](persistence.md#unknown-fields):

1. Upgrade the `go/` and API pins together, and never run Rust from older protos than the Go nodes
   in the same cluster. Until 2 and 3 exist, this is a requirement for mixed clusters.
2. Do not decode what does not need decoding. Keep `DataBlob`s, history event batches and payloads
   as bytes when passing them on.
3. In the persistence serialization layer (M3), keep unknown fields of messages that are modified
   and written back. Decode with a check against `FILE_DESCRIPTOR_SET`; if the blob contains unknown
   fields, keep the original bytes with the message and merge the unknown fields back when encoding.
   Unknown top-level fields can simply be appended to the encoding. Nested ones, in particular in
   map values and repeated fields, need matching by key, or a refusal to overwrite.
4. If 3 becomes complicated, evaluate a code generator that keeps unknown fields. All generated code
   is behind `temporal-proto`, but the types are used everywhere, so decide this before M4.

## Differential test

`evals/cmd/protodiff` (Go) and `rust/crates/temporal-proto/tests/go_compat.rs`, run by the
step "Compare protobuf encodings with Go" in CI:

1. Go encodes generated messages of every Temporal message type (empty, zero values with explicit
   presence, all fields with every top-level oneof alternative, random subsets) and hand-written cases.
2. Rust checks that both sides know the same message types and re-encodes the generated messages.
   It compares the hand-written cases with the same messages built in Rust and encodes those.
3. Go decodes the Rust encodings and compares.

Facts from the run https://github.com/auenkr/temporal-rs/actions/runs/51399284514: 1571 message
types on both sides, 9893 messages equal, 8937 of them byte-identical to Go's deterministic
encoding. **So encodings are equivalent but not always the same bytes**: never compare or hash
encoded messages across implementations. The cause of the byte differences was not investigated
(guess: field order around oneofs).

Not covered: generated messages stop at 200 submessages, and negative zero in floating point fields,
which prost probably omits (guess from its default check).
