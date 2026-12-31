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
