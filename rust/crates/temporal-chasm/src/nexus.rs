//! Nexus callbacks that complete an operation in a component (`nexus_completion.go`).

use base64::Engine;
use base64::alphabet::URL_SAFE;
use base64::engine::{GeneralPurpose, GeneralPurposeConfig};
use prost::Message;
use prost::bytes::Bytes;
use temporal_proto::temporal::api::common::v1::{Callback, callback};
use temporal_proto::temporal::server::api::persistence::v1::ChasmComponentRef;
use temporal_proto::temporal::server::api::token::v1::NexusOperationCompletion;

/// The URL of callbacks that stay inside the cluster. Users can see it.
pub const NEXUS_COMPLETION_HANDLER_URL: &str = "temporal://internal";

const CALLBACK_TOKEN_HEADER: &str = "temporal-callback-token";

/// Go's `base64.RawURLEncoding`, which ignores what the unused last bits contain.
const BASE64: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    GeneralPurposeConfig::new()
        .with_encode_padding(false)
        .with_decode_padding_mode(base64::engine::DecodePaddingMode::RequireNone)
        .with_decode_allow_trailing_bits(true),
);

/// A callback to the component with this serialized reference.
///
/// With `with_request_id`, the token carries the request ID, so that a completion still matches after
/// continue-as-new. Without it, the token has the form that older servers read.
pub fn generate_callback(
    component_ref: impl Into<Bytes>,
    request_id: &str,
    with_request_id: bool,
) -> Callback {
    let component_ref = component_ref.into();
    let token = if with_request_id {
        let completion = NexusOperationCompletion {
            component_ref,
            request_id: request_id.to_owned(),
            ..Default::default()
        };
        BASE64.encode(completion.encode_to_vec())
    } else {
        BASE64.encode(component_ref)
    };
    Callback {
        variant: Some(callback::Variant::Nexus(callback::Nexus {
            url: NEXUS_COMPLETION_HANDLER_URL.to_owned(),
            header: [(CALLBACK_TOKEN_HEADER.to_owned(), token)].into(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// The serialized component reference and the request ID of a callback token. The request ID is
/// empty for tokens of the old form.
pub fn unpack_callback_token(token: &str) -> Result<(Bytes, String), base64::DecodeError> {
    // Go skips line breaks.
    let token: String = token
        .chars()
        .filter(|c| !matches!(c, '\r' | '\n'))
        .collect();
    let raw = Bytes::from(BASE64.decode(token)?);
    if let Ok(completion) = NexusOperationCompletion::decode(raw.clone())
        && !completion.component_ref.is_empty()
        && ChasmComponentRef::decode(completion.component_ref.clone()).is_ok()
    {
        return Ok((completion.component_ref, completion.request_id));
    }
    Ok((raw, String::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::component_ref::{ComponentRef, ExecutionKey};

    fn token(callback: Callback) -> String {
        let Some(callback::Variant::Nexus(nexus)) = callback.variant else {
            panic!("not a Nexus callback");
        };
        assert_eq!(nexus.url, "temporal://internal");
        nexus.header["temporal-callback-token"].clone()
    }

    #[test]
    fn both_token_forms() {
        let key = ExecutionKey {
            namespace_id: "5f0a5d1c-9d3e-4a7b-8a51-0d5b0a1f2c3d".into(),
            business_id: "business".into(),
            run_id: "run".into(),
        };
        let mut reference = ComponentRef::root(key, 7);
        reference.path = vec!["Operations".into(), "5".into()];
        let bytes = Bytes::from(reference.serialize());
        for (with_request_id, request_id) in [(true, "request"), (false, "")] {
            let token = token(generate_callback(bytes.clone(), "request", with_request_id));
            assert_eq!(
                unpack_callback_token(&token).unwrap(),
                (bytes.clone(), request_id.to_owned())
            );
        }
    }

    #[test]
    fn decoding_follows_go() {
        assert!(unpack_callback_token("a=").is_err());
        assert!(unpack_callback_token("+/").is_err());
        // Unused bits and line breaks.
        assert_eq!(unpack_callback_token("_\nx").unwrap().0, &b"\xff"[..]);
    }
}
