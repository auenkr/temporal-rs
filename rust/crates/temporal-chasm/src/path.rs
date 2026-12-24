//! Encoded node paths, the keys under which nodes are persisted (`path_encoder.go`).
//!
//! Escaping everything up to `#` keeps a subtree together: it is the range from `foo` to `foo%`.
//! The own separator for items of a collection keeps these next to each other as well.

use temporal_common::error::ServiceError;

const NAME_SEPARATOR: char = '$';
const COLLECTION_SEPARATOR: char = '#';
const ESCAPE: char = '\\';

/// Encodes the names from the root to a node. `in_collection` says whether the node's parent is a
/// collection. The root has no names and the path `""`.
pub fn encode<S: AsRef<str>>(names: &[S], in_collection: bool) -> Result<String, ServiceError> {
    let mut encoded = String::new();
    for (i, name) in names.iter().enumerate() {
        let name = name.as_ref();
        if i > 0 {
            encoded.push(if in_collection && i == names.len() - 1 {
                COLLECTION_SEPARATOR
            } else {
                NAME_SEPARATOR
            });
        }
        if name.is_empty() {
            let names: Vec<_> = names.iter().map(AsRef::as_ref).collect();
            return Err(ServiceError::internal(format!(
                "path contains empty node name: [{}]",
                names.join(" ")
            )));
        }
        for c in name.chars() {
            if c == char::REPLACEMENT_CHARACTER {
                return Err(ServiceError::invalid_argument(format!(
                    "node name contains invalid UTF-8 code point: {name}"
                )));
            }
            if c == ESCAPE || c == NAME_SEPARATOR || c <= COLLECTION_SEPARATOR {
                encoded.push(ESCAPE);
            }
            encoded.push(c);
        }
    }
    Ok(encoded)
}

/// The names from the root to a node.
pub fn decode(encoded: &str) -> Result<Vec<String>, ServiceError> {
    if encoded.is_empty() {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    let mut name = String::new();
    let mut escaped = false;
    for c in encoded.chars() {
        match c {
            char::REPLACEMENT_CHARACTER => {
                return Err(ServiceError::invalid_argument(format!(
                    "encodedPath contains invalid UTF-8 code point: {encoded}"
                )));
            }
            c if escaped => {
                name.push(c);
                escaped = false;
            }
            ESCAPE => escaped = true,
            NAME_SEPARATOR | COLLECTION_SEPARATOR => names.push(std::mem::take(&mut name)),
            c => name.push(c),
        }
    }
    if escaped {
        return Err(ServiceError::internal(format!(
            "encoded path ends with escape character: {encoded}"
        )));
    }
    names.push(name);
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `TestDefaultPathEncoder_EncodeDecode`.
    #[test]
    fn round_trip() {
        for (names, in_collection, encoded) in [
            (&[][..], false, ""),
            (&["child"], false, "child"),
            (&["special\\#"], false, "special\\\\\\#"),
            (&[" !"], false, "\\ \\!"),
            (&["你好"], false, "你好"),
            (&["collection"], false, "collection"),
            (&["collection", "item"], true, "collection#item"),
            (&["collection", "⌘"], true, "collection#⌘"),
            (
                &["collection", "item", "data"],
                false,
                "collection$item$data",
            ),
            (
                &["collection", "item", "世界"],
                false,
                "collection$item$世界",
            ),
            (&["a$b", "c"], false, "a\\$b$c"),
        ] {
            assert_eq!(encode(names, in_collection).unwrap(), encoded);
            assert_eq!(decode(encoded).unwrap(), names);
        }
    }

    #[test]
    fn invalid_paths() {
        assert_eq!(
            encode(&["a", ""], false).unwrap_err().message(),
            "path contains empty node name: [a ]"
        );
        assert!(encode(&["\u{fffd}"], false).is_err());
        assert!(decode("a\u{fffd}").is_err());
        assert_eq!(
            decode("a\\").unwrap_err().message(),
            "encoded path ends with escape character: a\\"
        );
    }
}
