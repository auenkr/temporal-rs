//! Conversion between blobs and messages (`go/common/persistence/serialization`).

pub mod json;
mod unknown;

use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, OnceLock};

use prost::encoding::{WireType, encode_key, encode_varint};
use prost::{Message, Name};
use temporal_common::metrics::tags::Tag;
use temporal_common::metrics::{CounterDef, Handler, Unit};
use temporal_proto::temporal::api::common::v1 as commonpb;
use temporal_proto::temporal::api::enums::v1::EventType;
use temporal_proto::temporal::api::history::v1::{History, HistoryEvent};
use temporal_proto::temporal::server::api::enums::v1::ChecksumFlavor;
use temporal_proto::temporal::server::api::history::v1::{
    StrippedHistoryEvent, StrippedHistoryEvents,
};
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use crate::blob::{DataBlob, EncodingType};
use crate::error::{PersistenceError, Result};
use unknown::{Unknown, schema};

/// Go's `common.FirstEventID`.
pub const FIRST_EVENT_ID: i64 = 1;

/// Has no counterpart in Go.
const UNKNOWN_FIELDS_CONFLICTS: CounterDef = CounterDef::new(
    "persistence_unknown_fields_conflicts",
    "Records that could not be written without losing fields of a newer server.",
    Unit::None,
);

impl From<DataBlob> for commonpb::DataBlob {
    fn from(blob: DataBlob) -> Self {
        Self {
            encoding_type: blob.encoding_type as i32,
            data: blob.data.into(),
        }
    }
}

impl TryFrom<commonpb::DataBlob> for DataBlob {
    type Error = PersistenceError;

    fn try_from(blob: commonpb::DataBlob) -> Result<Self> {
        let encoding_type = match blob.encoding_type {
            0 => EncodingType::Unspecified,
            1 => EncodingType::Proto3,
            2 => EncodingType::Json,
            other => return Err(unknown_encoding(&other.to_string())),
        };
        Ok(Self::new(blob.data, encoding_type))
    }
}

fn unknown_encoding(encoding: &str) -> PersistenceError {
    PersistenceError::Deserialization(format!(
        "unknown or unsupported encoding type {encoding}, supported types: Json,Proto3"
    ))
}

static CONFLICT_METRICS: OnceLock<Handler> = OnceLock::new();

/// Counts records that cannot be written because of unknown fields in `handler`. Servers call this
/// once at startup, later calls have no effect. Not part of the managers' interceptor, because
/// services encode messages too.
pub fn count_conflicts_in(handler: Handler) {
    // An error means that there is a handler already.
    let _ = CONFLICT_METRICS.set(handler);
}

fn record_conflict(error: &PersistenceError) {
    let PersistenceError::UnknownFieldsConflict { message, field } = error else {
        return;
    };
    tracing::error!(%message, %field, "Cannot write a record without losing unknown fields.");
    if let Some(handler) = CONFLICT_METRICS.get() {
        UNKNOWN_FIELDS_CONFLICTS.with(handler).record_with(
            1,
            &[
                Tag::new("message_type", message.clone()),
                Tag::new("field", field.clone()),
            ],
        );
    }
}

/// Encodes a new message. To change a message that is stored already use [`Stored`].
pub fn encode(message: &impl Message) -> DataBlob {
    DataBlob::proto3(message.encode_to_vec())
}

/// Decodes a message that is only read. Fields that this version does not know are dropped, so the
/// result must not be written back; use [`Stored`] for that.
pub fn decode<T: Message + Default + Name>(blob: &DataBlob) -> Result<T> {
    match blob.encoding_type {
        EncodingType::Proto3 => T::decode(blob.data.as_slice()).map_err(|e| {
            PersistenceError::Deserialization(format!(
                "error deserializing using Proto3 encoding: {e}"
            ))
        }),
        EncodingType::Json => json::decode(&blob.data, false),
        EncodingType::Unspecified => Err(unknown_encoding(blob.encoding_type.as_str())),
    }
}

/// A message read from a store, with the fields that this version does not know.
///
/// It dereferences to the message. Encoding it writes the unknown fields back, like Go does, so a
/// change by this server does not erase what a newer one wrote.
///
/// If a singular message or map value was replaced instead of changed, the replacement inherits the
/// unknown fields of the old one; Go would drop them. See [`Stored::to_blob`] for repeated fields.
#[derive(Clone, Default)]
pub struct Stored<T> {
    message: T,
    unknown: Option<Arc<Origin>>,
}

#[derive(Debug, PartialEq)]
struct Origin {
    /// The message as it was read, encoded without the unknown fields.
    encoded: Vec<u8>,
    unknown: Unknown,
}

impl<T> Stored<T> {
    pub fn new(message: T) -> Self {
        Self {
            message,
            unknown: None,
        }
    }

    /// The message alone. Unknown fields are lost, so do not store the result.
    pub fn into_message(self) -> T {
        self.message
    }

    pub fn has_unknown_fields(&self) -> bool {
        self.unknown.is_some()
    }
}

impl<T: Message + Default + Name> Stored<T> {
    pub fn from_blob(blob: &DataBlob) -> Result<Self> {
        let message: T = decode(blob)?;
        // A JSON blob with unknown fields does not decode.
        if blob.encoding_type != EncodingType::Proto3 {
            return Ok(Self::new(message));
        }
        let unknown = unknown::collect(schema(), &T::full_name(), &blob.data)?;
        let unknown = (!unknown.is_empty()).then(|| {
            Arc::new(Origin {
                encoded: message.encode_to_vec(),
                unknown,
            })
        });
        Ok(Self { message, unknown })
    }

    /// Fails with [`PersistenceError::UnknownFieldsConflict`] if an element of a repeated field has
    /// unknown fields and was changed so that it cannot be identified. This is logged and counted.
    pub fn to_blob(&self) -> Result<DataBlob> {
        self.merged().inspect_err(record_conflict)
    }

    fn merged(&self) -> Result<DataBlob> {
        let encoded = self.message.encode_to_vec();
        let Some(origin) = &self.unknown else {
            return Ok(DataBlob::proto3(encoded));
        };
        unknown::merge(
            schema(),
            &T::full_name(),
            &origin.encoded,
            &origin.unknown,
            &encoded,
        )
        .map(DataBlob::proto3)
    }

    /// The size of the encoded message with its unknown fields, like Go's `proto.Size`.
    ///
    /// This hides `Message::encoded_len`, which does not count unknown fields and is still what
    /// `Message::encoded_len(&*stored)` calls. If [`Stored::to_blob`] fails, there is no encoding to
    /// measure and this is the size of the known fields.
    pub fn encoded_len(&self) -> usize {
        if self.unknown.is_some()
            && let Ok(blob) = self.merged()
        {
            return blob.data.len();
        }
        self.message.encoded_len()
    }
}

impl<T> From<T> for Stored<T> {
    fn from(message: T) -> Self {
        Self::new(message)
    }
}

impl<T> Deref for Stored<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.message
    }
}

impl<T> DerefMut for Stored<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.message
    }
}

impl<T: PartialEq> PartialEq for Stored<T> {
    fn eq(&self, other: &Self) -> bool {
        self.message == other.message && self.unknown == other.unknown
    }
}

impl<T: fmt::Debug> fmt::Debug for Stored<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)?;
        if self.unknown.is_some() {
            f.write_str(" (and unknown fields)")?;
        }
        Ok(())
    }
}

/// Encodes a `History`. Unknown fields of the events are kept.
pub fn serialize_events(events: &[Stored<HistoryEvent>]) -> Result<DataBlob> {
    let mut data = Vec::new();
    for event in events {
        put_field(&mut data, 1, &event.to_blob()?.data);
    }
    Ok(DataBlob::proto3(data))
}

/// Appends a length-delimited field.
pub(crate) fn put_field(out: &mut Vec<u8>, number: u32, value: &[u8]) {
    encode_key(number, WireType::LengthDelimited, out);
    encode_varint(value.len() as u64, out);
    out.extend_from_slice(value);
}

/// Like [`deserialize_events`], for events that are written back later.
pub fn deserialize_stored_events(blob: &DataBlob) -> Result<Vec<Stored<HistoryEvent>>> {
    /// `History` with undecoded events.
    #[derive(Clone, PartialEq, Message)]
    struct RawHistory {
        #[prost(bytes = "vec", repeated, tag = "1")]
        events: Vec<Vec<u8>>,
    }

    if blob.data.is_empty() {
        return Ok(Vec::new());
    }
    if blob.encoding_type != EncodingType::Proto3 {
        return Ok(deserialize_events(blob)?
            .into_iter()
            .map(Stored::new)
            .collect());
    }
    RawHistory::decode(blob.data.as_slice())
        .map_err(|e| {
            PersistenceError::Deserialization(format!(
                "error deserializing using Proto3 encoding: {e}"
            ))
        })?
        .events
        .into_iter()
        .map(|event| Stored::from_blob(&DataBlob::proto3(event)))
        .collect()
}

/// Unknown fields are dropped, so do not write the result back. An empty blob has no events,
/// whatever its encoding.
pub fn deserialize_events(blob: &DataBlob) -> Result<Vec<HistoryEvent>> {
    if blob.data.is_empty() {
        return Ok(Vec::new());
    }
    decode::<History>(blob).map(|history| history.events)
}

/// Reads only the IDs and versions of events.
pub fn deserialize_stripped_events(blob: &DataBlob) -> Result<Vec<StrippedHistoryEvent>> {
    if blob.data.is_empty() {
        return Ok(Vec::new());
    }
    let events: StrippedHistoryEvents = match blob.encoding_type {
        EncodingType::Json => json::decode(&blob.data, true)?,
        _ => decode(blob)?,
    };
    Ok(events.events)
}

/// Go's `WorkflowExecutionStateFromBlob`: records of old servers have no entry for the request that
/// started the workflow.
pub fn workflow_execution_state(blob: &DataBlob) -> Result<Stored<pb::WorkflowExecutionState>> {
    let mut state = Stored::<pb::WorkflowExecutionState>::from_blob(blob)?;
    if !state.create_request_id.is_empty() {
        let id = state.create_request_id.clone();
        state
            .request_ids
            .entry(id)
            .or_insert_with(|| pb::RequestIdInfo {
                event_type: EventType::WorkflowExecutionStarted as i32,
                event_id: FIRST_EVENT_ID,
                ..Default::default()
            });
    }
    Ok(state)
}

/// Go's `ChecksumFromBlob`: a checksum without a flavor stands for no checksum.
pub fn checksum(blob: &DataBlob) -> Result<Option<pb::Checksum>> {
    let checksum: pb::Checksum = decode(blob)?;
    Ok((checksum.flavor != ChecksumFlavor::Unspecified as i32).then_some(checksum))
}

/// Go's `QueueMetadataToBlob`, the only blob that is written as JSON.
pub fn encode_queue_metadata(metadata: &pb::QueueMetadata) -> Result<DataBlob> {
    Ok(DataBlob::new(json::encode(metadata)?, EncodingType::Json))
}

#[cfg(test)]
mod tests;

// ChasmNode.metadata is a nested message. Treat its length-delimited wire
// representation as bytes so Stored can preserve fields from newer servers.
#[derive(Clone, PartialEq, Message)]
struct PackedNode {
    #[prost(bytes = "vec", optional, tag = "1")]
    metadata: Option<Vec<u8>>,
    #[prost(message, optional, tag = "2")]
    data: Option<commonpb::DataBlob>,
}

pub fn pack_chasm_node(node: &crate::types::ChasmNode) -> Result<DataBlob> {
    if let Some(blob) = &node.cassandra_blob {
        return Ok(blob.clone());
    }
    if node.metadata.encoding_type != EncodingType::Proto3 {
        return Err(unknown_encoding(node.metadata.encoding_type.as_str()));
    }
    Ok(encode(&PackedNode {
        metadata: Some(node.metadata.data.clone()),
        data: node.data.clone().map(Into::into),
    }))
}

pub(crate) fn unpack_chasm_node(blob: &DataBlob) -> Result<crate::types::ChasmNode> {
    let node: PackedNode = crate::wire::decode(blob)?;
    Ok(crate::types::ChasmNode {
        metadata: DataBlob::proto3(node.metadata.unwrap_or_default()),
        data: node.data.map(TryInto::try_into).transpose()?,
        cassandra_blob: None,
    })
}
