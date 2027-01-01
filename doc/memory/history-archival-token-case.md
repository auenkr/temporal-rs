# Filestore history token casing

At main b9de5c6df, Go filestore uses encoding/json.Unmarshal on a
getHistoryToken. It accepts lower camel case field names. Rust's defaulted
PascalCase struct ignored both fields and looked for version zero. Serde
aliases accept this spelling while keeping emitted PascalCase bytes stable.

History archival cross-read uses a temporary ARCHIVE_DIR. Go checks that
the lower camel case input resumes version 10 at batch 1 (events 2 and 3)
and returns the same cursor as reading from the beginning. Rust consumes
that input with an explicit version 9 override and checks both the resumed
batch and Go cursor. This covers lower camel case only. Arbitrary mixed
case and duplicate fields remain outside the fixture.

[Run 53033708025](https://github.com/auenkr/temporal-rs/actions/runs/53033708025)
passed at 98e10df6a with the lower camel case fixture.

## Null batch index

Pinned Go 6f1263af4 unmarshals JSON null into a zero-initialized integer
without changing it. The null-index.token fixture selects version 10
and starts at batch zero. Both readers compare the resulting batches and
continuation bytes with the original first page. A quoted zero still
returns InvalidArgument with the corrupted-token message.

[Run 53034931446](https://github.com/auenkr/temporal-rs/actions/runs/53034931446)
passed at 645e40026 with both cursor fixtures and the quoted-zero control.
