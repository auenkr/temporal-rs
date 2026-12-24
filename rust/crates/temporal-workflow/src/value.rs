//! Values in payloads, as the data converter of the server's Go workers writes them
//! (`sdk.PreferProtoDataConverter`): protobuf messages in binary, everything else as JSON.

use prost::{Message, Name};
use serde::{Serialize, de::DeserializeOwned};
use temporal_common::payload::{self, ENCODING, MESSAGE_TYPE, encoding};
use temporal_persistence::serialization::json;
use temporal_proto::temporal::api::common::v1::{Payload, Payloads};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct DecodeError(pub String);

fn error(e: impl std::fmt::Display) -> DecodeError {
    DecodeError(format!("unable to decode: {e}"))
}

fn encoding_of(payload: &Payload) -> &[u8] {
    payload
        .metadata
        .get(ENCODING)
        .map_or(&[], |encoding| &encoding[..])
}

/// The first of several arguments or results.
pub fn first(payloads: Option<&Payloads>) -> Option<&Payload> {
    payloads?.payloads.first()
}

pub fn single(payload: Payload) -> Payloads {
    payload::payloads([payload])
}

/// Encodes a message.
pub fn message<T: Message + Name>(message: &T) -> Payload {
    let mut payload = payload::from_bytes(message.encode_to_vec());
    payload
        .metadata
        .insert(ENCODING.to_owned(), encoding::PROTO.into());
    payload
        .metadata
        .insert(MESSAGE_TYPE.to_owned(), T::full_name().into());
    payload
}

/// Decodes a message that was written in binary or as JSON. A nil value is an empty message, as
/// it is in Go.
pub fn to_message<T: Message + Name + Default>(
    payload: Option<&Payload>,
) -> Result<T, DecodeError> {
    let Some(payload) = payload else {
        return Ok(T::default());
    };
    let wire = encoding_of(payload);
    if wire == encoding::NIL.as_bytes() {
        Ok(T::default())
    } else if wire == encoding::PROTO.as_bytes() {
        T::decode(&payload.data[..]).map_err(error)
    } else if wire == encoding::PROTO_JSON.as_bytes() || wire == encoding::JSON.as_bytes() {
        json::decode(&payload.data, true).map_err(error)
    } else {
        Err(DecodeError(format!(
            "encoding {:?} is not a message",
            String::from_utf8_lossy(wire)
        )))
    }
}

/// Encodes a value as JSON.
pub fn json<T: Serialize + ?Sized>(value: &T) -> Payload {
    // Only maps with other keys than strings fail, which is a mistake in the caller.
    payload::encode(value).expect("the value can be written as JSON")
}

pub fn from_json<T: DeserializeOwned + Default>(
    payload: Option<&Payload>,
) -> Result<T, DecodeError> {
    payload.map_or_else(
        || Ok(T::default()),
        |payload| payload::decode(payload).map_err(error),
    )
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::common::v1::WorkflowExecution;

    use super::*;

    #[test]
    fn messages_are_read_in_both_encodings() {
        let execution = WorkflowExecution {
            workflow_id: "w".to_owned(),
            run_id: "r".to_owned(),
        };
        let binary = message(&execution);
        assert_eq!(
            &binary.metadata[MESSAGE_TYPE][..],
            b"temporal.api.common.v1.WorkflowExecution"
        );
        assert_eq!(to_message(Some(&binary)), Ok(execution.clone()));

        let mut json = payload::from_bytes(*br#"{"workflowId":"w","runId":"r","newer":1}"#);
        json.metadata
            .insert(ENCODING.to_owned(), encoding::PROTO_JSON.into());
        assert_eq!(to_message(Some(&json)), Ok(execution));
        assert_eq!(
            to_message(Some(&payload::nil())),
            Ok(WorkflowExecution::default())
        );
        assert!(to_message::<WorkflowExecution>(Some(&payload::from_bytes(*b"x"))).is_err());
    }
}
