//! Go's temporalproto decoder tries the exact protobuf name first, then
//! prefixes the enum type and converts the short spelling to screaming snake.
use std::collections::HashMap;

use serde::Deserialize;
use serde_json::value::RawValue;
use temporal_common::enums::GoEnum;
use temporal_proto::temporal::api::enums::v1::{EventType, WorkflowExecutionStatus};
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState;

#[derive(Deserialize)]
struct State<'a> {
    #[serde(borrow)]
    state: Option<&'a RawValue>,
    #[serde(borrow)]
    status: Option<&'a RawValue>,
    #[serde(borrow, rename = "requestIds", alias = "request_ids")]
    requests: Option<HashMap<String, Request<'a>>>,
}

#[derive(Deserialize)]
struct Request<'a> {
    #[serde(borrow, rename = "eventType", alias = "event_type")]
    event: Option<&'a RawValue>,
}

fn alias<E: GoEnum>(raw: Option<&RawValue>) -> Option<(&str, &'static str)> {
    let token = raw?.get();
    let name: String = serde_json::from_str(token).ok()?;
    if !name.is_ascii() || E::from_canonical_name(&name).is_some() {
        return None;
    }
    let mut canonical = String::from(E::PREFIX);
    let bytes = name.trim_end().as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if i > 0 {
            let prev = bytes[i - 1];
            let acronym_end = prev.is_ascii_uppercase()
                && b.is_ascii_uppercase()
                && bytes.get(i + 1).is_some_and(u8::is_ascii_lowercase);
            if acronym_end
                || (prev.is_ascii_lowercase() && b.is_ascii_uppercase())
                || (prev.is_ascii_digit() && b.is_ascii_alphabetic())
                || (prev.is_ascii_alphabetic() && b.is_ascii_digit())
            {
                canonical.push('_');
            }
        }
        canonical.push(match b {
            b' ' | b'-' | b'.' => '_',
            _ => b.to_ascii_uppercase() as char,
        });
    }
    Some((token, E::from_canonical_name(&canonical)?.canonical_name()))
}

// Replace only borrowed enum tokens. Keeping the rest of the original input
// lets the protobuf decoder still enforce duplicate fields and numeric ranges.
pub(super) fn normalize(data: &[u8]) -> Option<Vec<u8>> {
    let state: State<'_> = serde_json::from_slice(data).ok()?;
    let mut replacements = Vec::new();
    replacements.extend(alias::<WorkflowExecutionState>(state.state));
    replacements.extend(alias::<WorkflowExecutionStatus>(state.status));
    for request in state.requests.iter().flat_map(|requests| requests.values()) {
        replacements.extend(alias::<EventType>(request.event));
    }
    if replacements.is_empty() {
        return None;
    }
    replacements.sort_unstable_by_key(|(token, _)| token.as_ptr());
    let mut result = Vec::with_capacity(data.len());
    let mut cursor = 0;
    for (token, name) in replacements {
        let start = token.as_ptr() as usize - data.as_ptr() as usize;
        result.extend_from_slice(&data[cursor..start]);
        result.push(b'"');
        result.extend_from_slice(name.as_bytes());
        result.push(b'"');
        cursor = start + token.len();
    }
    result.extend_from_slice(&data[cursor..]);
    Some(result)
}
