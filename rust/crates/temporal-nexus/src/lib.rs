//! Nexus support shared by the services (`common/nexus`). Only what other crates need so far.

pub mod callback_token;
pub mod endpoint_registry;
pub mod header_prefixes;
pub mod url;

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
