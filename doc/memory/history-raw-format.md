# Raw History diagnostic byte coverage

Fixed Actions run 52075960825, job 161021295444, passed both lanes at `2ff42beb`. Mixed logs confirm V1 and V2 each matched the escaped three-branch diagnostic on both receivers. The original cursors still resumed successfully after rejection.

Run 52074032024, job 161015145593, passed Go and failed Rust: printable UTF-8 `café 雪` inside an otherwise invalid byte string was hex-escaped by Rust. Use UTF-8 chunks so valid text survives alongside escaped invalid bytes. A lossy conversion would silently replace distinct invalid bytes.

The branch-switch fixture's ordinary tokens are mostly printable UUIDs. The focused V1/V2 error probe decodes a copy of the saved cursor, appends a synthetic third history with repeated version 10 and all byte values, and requests an absent end version. The error occurs during version lookup, not a read of the synthetic branch. Compare the complete Go protobuf diagnostic and Internal status, require no data, then resume the original unmodified cursor.

Escaped quotes and backslashes precede literal doubled spaces and field-like strings inside the bytes. Only field spacing outside quoted values may vary. The branch also contains valid multibyte UTF-8 and invalid bytes. Both zero and nonzero current-history indexes are covered by the two takeovers.
