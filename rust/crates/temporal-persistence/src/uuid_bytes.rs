//! `go/common/primitives/uuid.go`.

use crate::error::Result;

/// Go's `ParseUUID`: the empty string is a nil UUID, stored as empty bytes.
pub fn parse(s: &str) -> Result<Vec<u8>> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    Ok(uuid::Uuid::parse_str(s)?.as_bytes().to_vec())
}

/// Go's `UUID.String`: anything that is not 16 bytes long becomes the empty string.
pub fn to_string(b: &[u8]) -> String {
    uuid::Uuid::from_slice(b)
        .map(|u| u.hyphenated().to_string())
        .unwrap_or_default()
}
