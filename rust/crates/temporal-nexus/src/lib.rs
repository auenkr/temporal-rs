//! Nexus support shared by the services (`common/nexus`). Only what other crates need so far.

pub mod callback_token;
pub mod client;
pub mod content;
pub mod endpoint_registry;
pub mod failure;
pub mod header_prefixes;
pub mod link;
pub mod url;

use prost::{Message, Name};
use temporal_common::payload::{ENCODING, MESSAGE_TYPE, encoding};
use temporal_proto::temporal::api::common::v1::Payload;

/// Callback URL that routes completions within Temporal.
pub const SYSTEM_CALLBACK_URL: &str = "temporal://system";

/// Endpoint of system operations, which the history service handles itself.
pub const SYSTEM_ENDPOINT: &str = "__temporal_system";

/// Metadata key that is `true` on payloads of system operations.
pub const SYSTEM_PAYLOAD_METADATA_KEY: &str = "__temporal_system_payload";

/// Header with the token of a callback, in lower case like all keys of validated headers.
pub const CALLBACK_TOKEN_HEADER: &str = "temporal-callback-token";

/// Header with the token of an operation (`HeaderOperationToken` of the Nexus SDK).
pub const OPERATION_TOKEN_HEADER: &str = "nexus-operation-token";

/// The payload of a system operation (`EncodeSystemPayload`).
pub fn encode_system_payload<T: Message + Name>(message: &T) -> Payload {
    let metadata = [
        (ENCODING, encoding::PROTO.to_owned()),
        (MESSAGE_TYPE, T::full_name()),
        (SYSTEM_PAYLOAD_METADATA_KEY, "true".to_owned()),
    ];
    Payload {
        metadata: metadata
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.into()))
            .collect(),
        data: message.encode_to_vec().into(),
        ..Default::default()
    }
}
