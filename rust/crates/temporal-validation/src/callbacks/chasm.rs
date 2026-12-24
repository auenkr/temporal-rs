//! What the callback checks need from the CHASM framework (`chasm/nexus_completion.go`).
//!
//! TODO(shared): replace with `temporal-chasm` once it has Nexus completions.

use base64::{
    Engine,
    alphabet::URL_SAFE,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};
use prost::Message;
use prost::encoding::{DecodeContext, WireType, decode_key, skip_field};
use temporal_proto::temporal::server::api::{
    persistence::v1::ChasmComponentRef, token::v1::NexusOperationCompletion,
};

/// Callback URL for components in the history service.
pub const NEXUS_COMPLETION_HANDLER_URL: &str = "temporal://internal";

/// Like `base64.RawURLEncoding` of Go, which ignores surplus bits.
const BASE64: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    GeneralPurposeConfig::new()
        .with_decode_allow_trailing_bits(true)
        .with_decode_padding_mode(DecodePaddingMode::RequireNone),
);

/// Go's text for any encoding error of a message.
const INVALID_MESSAGE: &str = "proto: cannot parse invalid wire-format data";

/// Decodes base64 like Go: line breaks are ignored, and errors name the position.
fn decode_base64(encoded: &str) -> Result<Vec<u8>, String> {
    let corrupt = |at: usize| format!("illegal base64 data at input byte {at}");
    let is_break = |c: u8| c == b'\n' || c == b'\r';
    let is_valid = |c: u8| c.is_ascii_alphanumeric() || c == b'-' || c == b'_' || is_break(c);
    if let Some(at) = encoded.bytes().position(|c| !is_valid(c)) {
        return Err(corrupt(at));
    }
    let digits: Vec<u8> = encoded.bytes().filter(|&c| !is_break(c)).collect();
    BASE64
        .decode(digits)
        .map_err(|_| corrupt(encoded.len().saturating_sub(1)))
}

/// Go treats a known tag with a different wire type as an unknown field.
/// In these two messages only ChasmComponentRef.archetype_id is a varint.
fn decode_token_message<M: Message + Default>(
    mut bytes: &[u8],
    varint_tag: Option<u32>,
) -> Result<M, prost::DecodeError> {
    let mut message = M::default();
    while !bytes.is_empty() {
        let (tag, wire) = decode_key(&mut bytes)?;
        let expected = if Some(tag) == varint_tag {
            WireType::Varint
        } else {
            WireType::LengthDelimited
        };
        if wire == expected {
            message.merge_field(tag, wire, &mut bytes, DecodeContext::default())?;
        } else {
            skip_field(wire, tag, &mut bytes, DecodeContext::default())?;
        }
    }
    Ok(message)
}

/// The component that a token is for. The outer error is about the token, the inner one about the
/// reference in it.
pub fn unpack_nexus_callback_token(
    token: &str,
) -> Result<Result<ChasmComponentRef, &'static str>, String> {
    let raw = decode_base64(token)?;
    if let Ok(completion) = decode_token_message::<NexusOperationCompletion>(&raw, None)
        && !completion.component_ref.is_empty()
        && let Ok(component) = decode_token_message(&completion.component_ref, Some(4))
    {
        return Ok(Ok(component));
    }
    // Older servers use the reference itself as the token.
    Ok(decode_token_message(&raw, Some(4)).map_err(|_| INVALID_MESSAGE))
}

#[cfg(test)]
pub fn generate_token(component: Vec<u8>, envelope: bool) -> String {
    let bytes = if envelope {
        NexusOperationCompletion {
            component_ref: component.into(),
            request_id: "request-id".into(),
            ..Default::default()
        }
        .encode_to_vec()
    } else {
        component
    };
    BASE64.encode(bytes).trim_end_matches('=').to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skips_mistyped_namespace_but_rejects_truncated_fields() {
        let raw = [9, 0, 0, 0, 0, 0, 0, 0, 0, 18, 1, b'b'];
        for envelope in [false, true] {
            let token = generate_token(raw.to_vec(), envelope);
            let component = unpack_nexus_callback_token(&token).unwrap().unwrap();
            assert!(component.namespace_id.is_empty());
            assert_eq!(component.business_id, "b");
        }
        let token = generate_token(raw[..8].to_vec(), false);
        assert!(unpack_nexus_callback_token(&token).unwrap().is_err());
    }

    #[test]
    fn decodes_base64_like_go() {
        for (encoded, expected) in [
            ("", Ok(vec![])),
            ("AQI", Ok(vec![1, 2])),
            ("AQ\nI\r", Ok(vec![1, 2])),
            // Bits beyond the last byte.
            ("AQJ", Ok(vec![1, 2])),
            ("-_8", Ok(vec![0xfb, 0xff])),
            ("%%%", Err(0)),
            ("AQI=", Err(3)),
            ("AQIDA", Err(4)),
        ] {
            let expected = expected.map_err(|at| format!("illegal base64 data at input byte {at}"));
            assert_eq!(decode_base64(encoded), expected, "{encoded:?}");
        }
    }
}
