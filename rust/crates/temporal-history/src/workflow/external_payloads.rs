//! Payloads that events refer to but that are stored elsewhere (`external_payload_size.go`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use prost::Message;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
use prost_types::field_descriptor_proto::Type;
use prost_types::{DescriptorProto, FileDescriptorSet};
use temporal_proto::temporal::api::common::v1::Payload;
use temporal_proto::temporal::api::history::v1::HistoryEvent;

use crate::error::{Error, Result};

const PAYLOAD: &str = ".temporal.api.common.v1.Payload";
const HISTORY_EVENT: &str = ".temporal.api.history.v1.HistoryEvent";
/// Go does not count these.
const SEARCH_ATTRIBUTES: &str = ".temporal.api.common.v1.SearchAttributes";

/// Message name to the fields that can contain payloads, with the message type of each field.
type Schema = BTreeMap<String, BTreeMap<u32, String>>;

static SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    let files = FileDescriptorSet::decode(temporal_proto::FILE_DESCRIPTOR_SET)
        .expect("the build script encoded the descriptors");
    let mut all = Schema::new();
    for file in &files.file {
        for message in &file.message_type {
            add_message(&mut all, &format!(".{}", file.package()), message);
        }
    }
    all.remove(SEARCH_ATTRIBUTES);

    let mut useful = BTreeSet::from([PAYLOAD.to_owned()]);
    loop {
        let before = useful.len();
        for (name, fields) in &all {
            if fields.values().any(|target| useful.contains(target)) {
                useful.insert(name.clone());
            }
        }
        if useful.len() == before {
            break;
        }
    }
    all.retain(|name, _| useful.contains(name));
    for fields in all.values_mut() {
        fields.retain(|_, target| useful.contains(target));
    }
    all
});

fn add_message(schema: &mut Schema, parent: &str, message: &DescriptorProto) {
    let name = format!("{parent}.{}", message.name());
    for nested in &message.nested_type {
        add_message(schema, &name, nested);
    }
    let fields = message.field.iter();
    let fields = fields.filter(|field| field.r#type() == Type::Message);
    let fields = fields.map(|field| (field.number() as u32, field.type_name().to_owned()));
    schema.insert(name, fields.collect());
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ExternalPayloads {
    pub count: i64,
    pub size: i64,
}

impl ExternalPayloads {
    pub fn add_event(&mut self, event: &HistoryEvent) -> Result<()> {
        self.scan(HISTORY_EVENT, &event.encode_to_vec())
            .map_err(|error| Error::internal(error.to_string()))
    }

    fn scan(&mut self, message: &str, mut bytes: &[u8]) -> Result<(), prost::DecodeError> {
        if message == PAYLOAD {
            let payload = Payload::decode(bytes)?;
            self.count += payload.external_payloads.len() as i64;
            let sizes = payload.external_payloads.iter().map(|p| p.size_bytes);
            self.size += sizes.sum::<i64>();
            return Ok(());
        }
        let fields = SCHEMA.get(message);
        while !bytes.is_empty() {
            let (number, wire_type) = decode_key(&mut bytes)?;
            let field = fields.and_then(|fields| fields.get(&number));
            match field {
                Some(field) if wire_type == WireType::LengthDelimited => {
                    // `event` was just encoded, so the length is right.
                    let length = decode_varint(&mut bytes)? as usize;
                    let (content, rest) = bytes.split_at(length);
                    self.scan(field, content)?;
                    bytes = rest;
                }
                _ => skip_field(wire_type, number, &mut bytes, DecodeContext::default())?,
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::common::v1::payload::ExternalPayloadDetails;
    use temporal_proto::temporal::api::common::v1::{Header, Memo, Payloads, SearchAttributes};
    use temporal_proto::temporal::api::failure::v1::Failure;
    use temporal_proto::temporal::api::history::v1::WorkflowExecutionStartedEventAttributes;
    use temporal_proto::temporal::api::history::v1::history_event::Attributes;

    use super::*;

    fn payload(sizes: &[i64]) -> Payload {
        let details = |size: &i64| ExternalPayloadDetails { size_bytes: *size };
        Payload {
            data: "data".into(),
            external_payloads: sizes.iter().map(details).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn counts_all_but_search_attributes() {
        let attributes = WorkflowExecutionStartedEventAttributes {
            attempt: 3,
            input: Some(Payloads {
                payloads: vec![payload(&[1, 2]), payload(&[])],
            }),
            header: Some(Header {
                fields: [("a".to_owned(), payload(&[4]))].into(),
            }),
            memo: Some(Memo {
                fields: [("b".to_owned(), payload(&[8]))].into(),
            }),
            continued_failure: Some(Failure {
                cause: Some(Box::new(Failure {
                    encoded_attributes: Some(payload(&[16])),
                    ..Default::default()
                })),
                ..Default::default()
            }),
            search_attributes: Some(SearchAttributes {
                indexed_fields: [("c".to_owned(), payload(&[32]))].into(),
            }),
            ..Default::default()
        };
        let event = HistoryEvent {
            event_id: 1,
            attributes: Some(Attributes::WorkflowExecutionStartedEventAttributes(
                attributes,
            )),
            ..Default::default()
        };
        let mut found = ExternalPayloads::default();
        found.add_event(&event).unwrap();
        assert_eq!(found, ExternalPayloads { count: 5, size: 31 });
    }
}
