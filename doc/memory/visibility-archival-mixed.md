# Shared filestore visibility pagination

The existing filters fixture uses separate writer directories. The mixed
fixture uses one temporary namespace and saves a Go cursor before Rust
adds two records behind it. The time range excludes offset 0 and includes
offset 4, in nanoseconds after 1700000001123456789. Offset 5 is too new.

Go returns go-4 at size one. At size two Rust sees rust-3 and one of
go-2 and rust-2. Go independently checks the middle cursor bytes, then
resumes with Rust's cursor for the other tied run and go-1. Both readers
must return an empty terminal page after that full page.

Pinned Go uses encoding/json case-insensitive field matching. Rust's
visibility token previously required LastCloseTime and LastRunID exactly.
The decoder now also accepts lastCloseTime and lastRunId or lastRunID,
while keeping the canonical Go spelling on output. This covers selected
aliases, not arbitrary case folding or a snapshot of concurrent writes.

[Run 53038200978](https://github.com/auenkr/temporal-rs/actions/runs/53038200978)
passed at ab29ec7e0, including mixed_visibility_resume and pinned Go
readback. The test helper needs an explicit &[u8] parameter so each
temporary token is borrowed only for its own call (E0597 in 53037926259).
