//! Encoded sizes as Go computes them, for messages that contain maps.
//!
//! Go always writes the key and value of a map entry, while prost leaves out empty ones. Go's size
//! counts for limits, so that both servers accept the same requests.

use prost::{Message, length_delimiter_len};
use std::collections::BTreeMap;
use temporal_proto::temporal::api::common::v1::{
    Callback, Header, Memo, Payload, Payloads, callback,
};

/// The size of a field with a length and a tag that takes `tag` bytes.
fn field(tag: usize, len: usize) -> usize {
    tag + length_delimiter_len(len) + len
}

/// Strings and bytes are left out if they are empty.
fn scalar(len: usize) -> usize {
    if len == 0 { 0 } else { field(1, len) }
}

fn entry(key: usize, value: usize) -> usize {
    field(1, field(1, key) + field(1, value))
}

pub fn payload(payload: &Payload) -> usize {
    let metadata = payload.metadata.iter();
    let external = payload.external_payloads.iter();
    metadata
        .map(|(key, value)| entry(key.len(), value.len()))
        .sum::<usize>()
        + scalar(payload.data.len())
        + external.map(|p| field(1, p.encoded_len())).sum::<usize>()
}

pub fn payloads(payloads: &Payloads) -> usize {
    payloads.payloads.iter().map(|p| field(1, payload(p))).sum()
}

pub fn optional_payloads(message: Option<&Payloads>) -> usize {
    message.map_or(0, payloads)
}

fn named_payloads(fields: &BTreeMap<String, Payload>) -> usize {
    fields
        .iter()
        .map(|(key, value)| entry(key.len(), payload(value)))
        .sum()
}

pub fn header(header: &Header) -> usize {
    named_payloads(&header.fields)
}

pub fn memo(memo: &Memo) -> usize {
    named_payloads(&memo.fields)
}

pub fn callback(callback: &Callback) -> usize {
    let variant = callback.variant.as_ref().map(|variant| match variant {
        callback::Variant::Nexus(nexus) => {
            let header = nexus.header.iter();
            scalar(nexus.url.len())
                + header
                    .map(|(key, value)| entry(key.len(), value.len()))
                    .sum::<usize>()
        }
        callback::Variant::Internal(internal) => internal.encoded_len(),
        callback::Variant::NexusHandler(handler) => {
            let context = handler.source_context.as_ref();
            scalar(handler.task_queue_name.len())
                + scalar(handler.service.len())
                + scalar(handler.operation.len())
                + context.map_or(0, |context| field(1, payload(context)))
        }
    });
    let links = callback
        .links
        .iter()
        .map(|link| field(2, link.encoded_len()));
    variant.map_or(0, |len| field(1, len)) + links.sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{batch_job, nexus_callback, nexus_handler_callback};

    #[test]
    fn matches_the_encoding_without_empty_map_entries() {
        for mut message in [
            nexus_callback(),
            nexus_handler_callback(),
            Callback::default(),
        ] {
            assert_eq!(callback(&message), message.encoded_len());
            message.links = vec![batch_job("a"), batch_job(&"b".repeat(200))];
            assert_eq!(callback(&message), message.encoded_len());
        }
    }

    #[test]
    fn counts_empty_keys_and_values() {
        let message = Payload {
            metadata: [(String::new(), Default::default())].into(),
            ..Default::default()
        };
        // Entry, its length, and an empty key and value of two bytes each.
        assert_eq!(payload(&message), 6);
    }
}
