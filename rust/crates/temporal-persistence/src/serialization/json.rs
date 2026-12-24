//! Protobuf JSON, for blobs with `ENCODING_TYPE_JSON`.
//!
//! Go reads them with `temporalproto.CustomJSONUnmarshalOptions`, which also accepts the enum names
//! and payload shorthands of old versions. Those are errors here.

use std::sync::LazyLock;

use prost::{Message, Name};
use prost_reflect::{DescriptorPool, DeserializeOptions, DynamicMessage, MessageDescriptor};

use crate::error::{PersistenceError, Result};

fn descriptor<T: Name>() -> Result<MessageDescriptor> {
    static POOL: LazyLock<DescriptorPool> = LazyLock::new(|| {
        DescriptorPool::decode(temporal_proto::FILE_DESCRIPTOR_SET)
            .expect("the embedded descriptor set is valid")
    });
    let name = T::full_name();
    POOL.get_message_by_name(&name)
        .ok_or_else(|| PersistenceError::Internal(format!("no descriptor for message {name}")))
}

/// Fails for unknown fields unless they are to be discarded.
pub fn decode<T: Message + Default + Name>(data: &[u8], discard_unknown: bool) -> Result<T> {
    let error = |e: &dyn std::fmt::Display| {
        PersistenceError::Deserialization(format!("error deserializing using Json encoding: {e}"))
    };
    let mut json = serde_json::Deserializer::from_slice(data);
    let options = DeserializeOptions::new().deny_unknown_fields(!discard_unknown);
    let message = DynamicMessage::deserialize_with_options(descriptor::<T>()?, &mut json, &options)
        .map_err(|e| error(&e))?;
    json.end().map_err(|e| error(&e))?;
    T::decode(message.encode_to_vec().as_slice()).map_err(|e| error(&e))
}

pub(super) fn encode<T: Message + Name>(message: &T) -> Result<Vec<u8>> {
    let error = |e: &dyn std::fmt::Display| {
        PersistenceError::Serialization(format!("error serializing using Json encoding: {e}"))
    };
    let message = DynamicMessage::decode(descriptor::<T>()?, message.encode_to_vec().as_slice())
        .map_err(|e| error(&e))?;
    serde_json::to_vec(&message).map_err(|e| error(&e))
}
