# Search attributes (`rust/crates/temporal-searchattribute`)

Ports `common/searchattribute` and `sadefs`. History, frontend, matching, archival and visibility use it.

| Go | Rust |
| --- | --- |
| `sadefs` constants, maps, `IsMappable`, `GetSqlDbColName` ... | module `sadefs`; `is_mappable`, `sql_column` ... |
| `NameTypeMap`, `MergeNameTypeMaps` | `NameTypeMap`, `merge`. `get_type(name, customCategory\|predefinedCategory)` is `get_user_type` |
| `any` as a value | `Option<Value>`; `None` removes the attribute |
| `sadefs.EncodeValue`, `DecodeValue`, `DecodeKeywordList` | `encode_value`, `decode_value`, `decode_keyword_list` |
| `Encode`, `Decode`, `Stringify`, `Parse` | `encode`, `decode`, `stringify`, `parse`; they return a result and the last error |
| `ApplyTypeMap`, `AddSearchAttributes` | `apply_type_map`, `add` (takes encoded fields, so it does not need CHASM) |
| `GetFromEvent`, `SetToEvent` | `event_field`, `event_field_mut` |
| `Provider`, `Manager`, `NewManager` | the same traits, async; `CachedManager` |
| `Mapper`, `MapperProvider`, `backCompMapper` | `Mapper` (sync), `MapperProvider` (async), `BackCompatMapper` |
| `NewMapperProvider` | `NamespaceMapperProvider`; `temporal_namespace::Registry` gives it the aliases |
| `NewValidator` | `Validator`; the visibility manager implements `VisibilityStore` |
| `test_provider.go` | module `testing` |

`ClusterMetadataStore` is what `CachedManager` needs from persistence. Its implementation must apply the
given `CallerInfo` to the rate limits of the database and must keep unknown fields of the metadata. It is
`temporal_namespace_store::SearchAttributes`. To keep unknown fields it reads the row again before it saves.
A version conflict is `Unavailable`, as in Go. `TestRustSearchAttributes` in `temporal-persistence-interop`
lets Go and Rust read and change each other's attributes, also at the same time.

## Rules that are easy to miss

- The type travels as a name in the payload metadata key `type`. A type from the type map wins over it.
- All types accept JSON lists. A list with one item is that item and an empty list is no value, unless lists are
  allowed. `[null]` is a valid keyword list with an empty string; the validator only counts and logs it.
- Go 1.27 unescapes timestamps before it parses them; Go 1.26 did not. The differential test found this.
- `alias_fields` never returns `InvalidArgument` for a field without an alias: workers shut down when a poll returns it.
- A custom attribute of the cluster (legacy) wins over a namespace alias of the same name.
- An `Unavailable` database is an error only while the cache is empty. Then the error itself is cached for up to a
  second, in which reads succeed without any custom attributes. This is Go's behavior.

## Tests

The Go unit tests are ported. `tests/go_compat.rs` compares about 12,000 cases with the pinned Go server: name rules,
encoded bytes, text conversion, aliases, and the messages of the validator. `reference/` has the Go program that
writes the cases. `searchattribute-compat.yml` runs both.

## Differences from Go

- Attributes are visited in name order, in Go in random order. This decides which of several errors is returned.
- Texts of `Error` differ. `ServiceError` messages are equal, except: `value from <...>` for values that cannot be
  decoded has another payload format, and Go garbles values with a percent sign (it uses them as a format string).
- Timestamps with an offset of 24 hours are rejected. Go reads them but cannot write them again.
- `parse` does not read floats with underscores or in hexadecimal. Only archivers use it, on text from `stringify`.
- Attributes whose type number is not known are left out of the type map with an error log.
- The size of a message with empty payload values can differ by two bytes per value (`prost` leaves out empty map
  values). It counts only for the total size limit.
