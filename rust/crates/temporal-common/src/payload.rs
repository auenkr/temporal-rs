//! Values inside `Payload` messages, as the default data converter of the Go SDK stores them.

use std::{borrow::Cow, collections::HashMap, hash::BuildHasher};

use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
use serde::{Serialize, de::DeserializeOwned};
use temporal_proto::temporal::api::common::v1::{Memo, Payload, Payloads, SearchAttributes};

use crate::go::json;

pub const ENCODING: &str = "encoding";
pub const MESSAGE_TYPE: &str = "messageType";

pub mod encoding {
    pub const NIL: &str = "binary/null";
    pub const BINARY: &str = "binary/plain";
    pub const JSON: &str = "json/plain";
    pub const PROTO_JSON: &str = "json/protobuf";
    pub const PROTO: &str = "binary/protobuf";
}

#[derive(Debug, thiserror::Error)]
pub enum PayloadError {
    #[error("metadata is not set")]
    NoMetadata,
    #[error("payload encoding metadata is not set")]
    NoEncoding,
    #[error("encoding {0}: payload encoding is not supported")]
    UnsupportedEncoding(String),
    #[error("unable to encode: {0}")]
    Encode(serde_json::Error),
    #[error("unable to decode: {0}")]
    Decode(serde_json::Error),
}

fn new(encoding: &str, data: Vec<u8>) -> Payload {
    Payload {
        metadata: HashMap::from([(ENCODING.to_owned(), encoding.into())]),
        data: data.into(),
        ..Default::default()
    }
}

pub fn nil() -> Payload {
    new(encoding::NIL, Vec::new())
}

pub fn from_bytes(bytes: impl Into<Vec<u8>>) -> Payload {
    new(encoding::BINARY, bytes.into())
}

pub fn from_string(s: &str) -> Payload {
    // Strings can always be written as JSON.
    new(encoding::JSON, json::to_vec(s).unwrap_or_default())
}

/// Encodes a value as JSON. Use [`nil`] and [`from_bytes`] for what Go's converter does not
/// encode as JSON.
pub fn encode<T: Serialize + ?Sized>(value: &T) -> Result<Payload, PayloadError> {
    let data = json::to_vec(value).map_err(PayloadError::Encode)?;
    Ok(new(encoding::JSON, data))
}

fn encoding_of(payload: &Payload) -> Result<Cow<'_, str>, PayloadError> {
    if payload.metadata.is_empty() {
        return Err(PayloadError::NoMetadata);
    }
    payload
        .metadata
        .get(ENCODING)
        .map(|encoding| String::from_utf8_lossy(encoding))
        .ok_or(PayloadError::NoEncoding)
}

/// Decodes a JSON value. A nil payload is the default value.
pub fn decode<T: DeserializeOwned + Default>(payload: &Payload) -> Result<T, PayloadError> {
    match &*encoding_of(payload)? {
        encoding::NIL => Ok(T::default()),
        encoding::JSON => serde_json::from_slice(&payload.data).map_err(PayloadError::Decode),
        other => Err(PayloadError::UnsupportedEncoding(other.into())),
    }
}

/// Describes a payload for people.
pub fn to_string(payload: &Payload) -> String {
    let encoding = match encoding_of(payload) {
        Ok(encoding) => encoding,
        Err(e) => return e.to_string(),
    };
    match &*encoding {
        encoding::NIL => "nil".into(),
        encoding::BINARY | encoding::PROTO => STANDARD_NO_PAD.encode(&payload.data),
        encoding::JSON | encoding::PROTO_JSON => String::from_utf8_lossy(&payload.data).into(),
        other => PayloadError::UnsupportedEncoding(other.into()).to_string(),
    }
}

pub fn payloads(payloads: impl IntoIterator<Item = Payload>) -> Payloads {
    Payloads {
        payloads: payloads.into_iter().collect(),
    }
}

pub fn payloads_to_string(payloads: Option<&Payloads>) -> String {
    let texts: Vec<_> = payloads
        .iter()
        .flat_map(|p| &p.payloads)
        .map(to_string)
        .collect();
    format!("[{}]", texts.join(", "))
}

/// Whether setting a field to this payload removes the field.
pub fn is_nil(payload: &Payload) -> bool {
    matches!(&payload.data[..], b"" | b"null" | b"[]")
}

/// Applies the changes in `changes` to `fields`; nil payloads remove fields.
pub fn merge<S: BuildHasher>(
    fields: &mut HashMap<String, Payload, S>,
    changes: impl IntoIterator<Item = (String, Payload)>,
) {
    for (key, payload) in changes {
        if is_nil(&payload) {
            fields.remove(&key);
        } else {
            fields.insert(key, payload);
        }
    }
}

/// Drops nil fields, and the whole message if none are left.
pub fn filter_nil_search_attributes(attributes: Option<SearchAttributes>) -> Option<SearchAttributes> {
    let mut indexed_fields = attributes?.indexed_fields;
    indexed_fields.retain(|_, payload| !is_nil(payload));
    (!indexed_fields.is_empty()).then_some(SearchAttributes { indexed_fields })
}

/// Drops nil fields, and the whole message if none are left.
pub fn filter_nil_memo(memo: Option<Memo>) -> Option<Memo> {
    let mut fields = memo?.fields;
    fields.retain(|_, payload| !is_nil(payload));
    (!fields.is_empty()).then_some(Memo { fields })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describes_payloads() {
        let all = payloads([
            from_string("a<b"),
            encode(&vec![1, 2]).unwrap(),
            from_bytes([1, 2]),
            nil(),
            Payload::default(),
            new("mine", vec![]),
        ]);
        assert_eq!(
            payloads_to_string(Some(&all)),
            r#"["a\u003cb", [1,2], AQI, nil, metadata is not set, encoding mine: payload encoding is not supported]"#
        );
        assert_eq!(payloads_to_string(None), "[]");
        assert_eq!(decode::<String>(&from_string("a<b")).unwrap(), "a<b");
        assert_eq!(decode::<i64>(&nil()).unwrap(), 0);
        assert!(decode::<i64>(&from_bytes([1])).is_err());
    }

    #[test]
    fn nil_payloads_remove_fields() {
        let mut fields = HashMap::from([
            ("a".to_owned(), from_string("a")),
            ("b".to_owned(), from_string("b")),
        ]);
        let empty = encode::<[i64]>(&[]).unwrap();
        merge(&mut fields, [("a".to_owned(), empty.clone()), ("c".to_owned(), from_string("c"))]);
        let mut keys: Vec<_> = fields.keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, ["b", "c"]);
        let memo = Memo {
            fields: HashMap::from([("a".to_owned(), empty)]),
        };
        assert_eq!(filter_nil_memo(Some(memo)), None);
    }
}
