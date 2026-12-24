//! Memos as visibility stores keep them. The one of a CHASM execution has the memo of the user and
//! that of the component as fields.

use prost::Message;
use temporal_common::payload::{self, encoding};
use temporal_persistence::{DataBlob, EncodingType, PersistenceError, Result, serialization::json};
use temporal_proto::temporal::api::common::v1::{Memo, Payload};

const USER_MEMO: &str = "__user__";
const CHASM_MEMO: &str = "__chasm__";

pub(crate) fn serialize(memo: Option<&Memo>) -> DataBlob {
    DataBlob::proto3(memo.map(Memo::encode_to_vec).unwrap_or_default())
}

pub(crate) fn deserialize(blob: &DataBlob) -> Result<Memo> {
    if blob.data.is_empty() {
        return Ok(Memo::default());
    }
    match blob.encoding_type {
        EncodingType::Proto3 => Memo::decode(blob.data.as_slice())
            .map_err(|e| error("unable to deserialize memo from data blob", e)),
        other => Err(PersistenceError::Deserialization(format!(
            "unknown or unsupported encoding type {}, supported types: {}",
            other.as_str(),
            EncodingType::Proto3.as_str()
        ))),
    }
}

/// Returns the memo of the user and that of the CHASM component.
pub(crate) fn split(mut memo: Memo) -> Result<(Option<Memo>, Option<Payload>)> {
    let user = match memo.fields.remove(USER_MEMO) {
        Some(payload) => decode_message(&payload)?,
        None => None,
    };
    Ok((user, memo.fields.remove(CHASM_MEMO)))
}

/// The Go SDK encodes messages as JSON, but also decodes the binary format.
fn decode_message(payload: &Payload) -> Result<Option<Memo>> {
    let failed = |e: &dyn std::fmt::Display| {
        error(
            "unable to decode user memo from combined memo payload",
            e.to_string(),
        )
    };
    let encoding = payload.metadata.get(payload::ENCODING);
    match encoding.map(|e| String::from_utf8_lossy(e)).as_deref() {
        Some(encoding::NIL) => Ok(None),
        Some(encoding::PROTO_JSON) => json::decode(&payload.data, true)
            .map(Some)
            .map_err(|e| failed(&e)),
        Some(encoding::PROTO) => Memo::decode(payload.data.clone())
            .map(Some)
            .map_err(|e| failed(&e)),
        Some(other) => Err(failed(&format_args!(
            "encoding {other}: payload encoding is not supported"
        ))),
        None => Err(failed(&"payload encoding metadata is not set")),
    }
}

fn error(what: &str, e: impl std::fmt::Display) -> PersistenceError {
    PersistenceError::Deserialization(format!(
        "error deserializing using Proto3 encoding: {what}: {e}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memo(name: &str, payload: Payload) -> Memo {
        Memo {
            fields: [(name.to_owned(), payload)].into(),
        }
    }

    fn message(encoding: &str, data: impl Into<Vec<u8>>) -> Payload {
        let mut payload = payload::from_bytes(data);
        payload
            .metadata
            .insert(payload::ENCODING.into(), encoding.to_owned().into());
        payload
    }

    #[test]
    fn reads_what_it_writes() {
        assert_eq!(serialize(None), DataBlob::proto3(Vec::new()));
        let memo = memo("k", payload::from_string("v"));
        assert_eq!(deserialize(&serialize(Some(&memo))), Ok(memo));

        let json = DataBlob::new("{}", EncodingType::Json);
        assert!(deserialize(&json).is_err());
        let empty = DataBlob::new("", EncodingType::Json);
        assert_eq!(deserialize(&empty), Ok(Memo::default()));
    }

    #[test]
    fn splits_the_memo_of_chasm_executions() {
        let user = memo("k", payload::from_string("v"));
        // As the Go SDK writes it.
        let json =
            br#"{"fields":{"k":{"metadata":{"encoding":"anNvbi9wbGFpbg=="},"data":"InYi"}}}"#;
        for payload in [
            message(encoding::PROTO_JSON, json),
            message(encoding::PROTO, user.encode_to_vec()),
        ] {
            let mut combined = memo(USER_MEMO, payload);
            let chasm = payload::from_string("component");
            combined.fields.insert(CHASM_MEMO.into(), chasm.clone());
            assert_eq!(split(combined), Ok((Some(user.clone()), Some(chasm))));
        }
        assert_eq!(split(Memo::default()), Ok((None, None)));
        assert_eq!(split(memo(USER_MEMO, payload::nil())), Ok((None, None)));
        assert!(split(memo(USER_MEMO, payload::from_string("text"))).is_err());
    }
}
