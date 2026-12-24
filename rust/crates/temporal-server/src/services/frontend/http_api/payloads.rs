//! Temporal JSON shorthand applies to Payloads wherever the protobuf schema
//! declares them, including query arguments and nested history events.
use super::*;
use temporal_common::payload;
use temporal_proto::temporal::api::common::v1::Payloads;

#[derive(Clone, Copy, Default)]
pub(super) struct Format {
    pub pretty: bool,
    pub full: bool,
}

impl Format {
    pub fn from_header(headers: &HeaderMap, key: &str) -> Self {
        let mime = headers
            .get(key)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .split(';')
            .next()
            .unwrap_or_default()
            .trim();
        match mime {
            "application/json+pretty" => Self {
                pretty: true,
                full: false,
            },
            "application/json+no-payload-shorthand" => Self {
                pretty: false,
                full: true,
            },
            "application/json+pretty+no-payload-shorthand" => Self {
                pretty: true,
                full: true,
            },
            _ => Self::default(),
        }
    }

    pub fn response(uri: &Uri, headers: &HeaderMap) -> Self {
        let mut flags = Self::default();
        for (key, _) in form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
            match key.as_ref() {
                "pretty" => flags.pretty = true,
                "noPayloadShorthand" => flags.full = true,
                _ => {}
            }
        }
        if flags.pretty || flags.full {
            flags
        } else {
            Self::from_header(headers, "accept")
        }
    }

    pub fn content_type(self) -> &'static str {
        match (self.pretty, self.full) {
            (true, true) => "application/json+pretty+no-payload-shorthand",
            (true, false) => "application/json+pretty",
            (false, true) => "application/json+no-payload-shorthand",
            (false, false) => "application/json",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Direction {
    Input,
    Output,
}

pub(super) fn convert(
    value: &mut Json,
    descriptor: MessageDescriptor,
    direction: Direction,
) -> Result<(), Status> {
    if descriptor.full_name() == "temporal.api.common.v1.Payloads" {
        match direction {
            Direction::Input => {
                if let Some(items) = value.as_array() {
                    let list = items
                        .iter()
                        .map(payload::encode)
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| Status::invalid_argument(e.to_string()))?;
                    let bytes = payload::payloads(list).encode_to_vec();
                    let encoded = DynamicMessage::decode(descriptor, bytes.as_slice())
                        .map_err(|e| Status::internal(e.to_string()))?;
                    *value = serde_json::to_value(encoded)
                        .map_err(|e| Status::internal(e.to_string()))?;
                }
            }
            Direction::Output => {
                let message = DynamicMessage::deserialize(descriptor, value.clone())
                    .map_err(|e| Status::internal(e.to_string()))?;
                let list = message
                    .transcode_to::<Payloads>()
                    .map_err(|e| Status::internal(e.to_string()))?;
                // Preserve opaque codecs and extra metadata in their full representation.
                if list.payloads.iter().all(|p| p.metadata.len() == 1)
                    && let Ok(items) = list
                        .payloads
                        .iter()
                        .map(payload::decode::<Json>)
                        .collect::<Result<Vec<_>, _>>()
                {
                    *value = Json::Array(items);
                }
            }
        }
        return Ok(());
    }
    let Some(object) = value.as_object_mut() else {
        return Ok(());
    };
    for (key, item) in object {
        let Some(field) = descriptor
            .get_field_by_json_name(key)
            .or_else(|| descriptor.get_field_by_name(key))
        else {
            continue;
        };
        let Kind::Message(child) = field.kind() else {
            continue;
        };
        if field.is_list() {
            if let Some(items) = item.as_array_mut() {
                for entry in items {
                    convert(entry, child.clone(), direction)?;
                }
            }
        } else if !field.is_map() {
            convert(item, child, direction)?;
        }
    }
    Ok(())
}

#[test]
fn nested_query_args_round_trip_without_reinterpreting_user_keys() {
    let (pool, _) = bindings().unwrap();
    let descriptor = pool
        .get_message_by_name("temporal.api.workflowservice.v1.QueryWorkflowRequest")
        .unwrap();
    let original = json!({"query":{"queryArgs":[{"payloads":[1,2]},true,"text"]}});
    let mut body = original.clone();
    convert(&mut body, descriptor.clone(), Direction::Input).unwrap();
    assert_eq!(
        body["query"]["queryArgs"]["payloads"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    convert(&mut body, descriptor, Direction::Output).unwrap();
    assert_eq!(body, original);
}
