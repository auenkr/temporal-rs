//! Payloads as content of Nexus requests and responses (`common/nexus/payload_serializer.go`).

use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;
use prost::Message;
use temporal_common::go::strconv;
use temporal_proto::temporal::api::common::v1::Payload;

const TEMPORAL_PAYLOAD: &str = "application/x-temporal-payload";
const UNKNOWN: &str = "unknown/nexus-content";

/// The headers that describe content, without the prefix `content-`.
pub type ContentHeader = BTreeMap<String, String>;

fn is_token_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`{|}~".contains(&c)
}

fn is_token(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(is_token_char)
}

fn token(text: &str) -> (&str, &str) {
    let end = text.bytes().position(|c| !is_token_char(c));
    text.split_at(end.unwrap_or(text.len()))
}

/// Reads a token or a quoted string.
fn parameter_value(text: &str) -> Option<(String, &str)> {
    let Some(quoted) = text.strip_prefix('"') else {
        let (value, rest) = token(text);
        return (!value.is_empty()).then(|| (value.to_owned(), rest));
    };
    let mut value = String::new();
    let mut chars = quoted.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Some((value, &quoted[i + 1..])),
            '\r' | '\n' => return None,
            '\\' => {
                // Other backslashes stand for themselves.
                let special = chars.next_if(|(_, next)| "()<>@,;:\\\"/[]?=".contains(*next));
                value.push(special.map_or(c, |(_, next)| next));
            }
            c => value.push(c),
        }
    }
    None
}

fn parameter(text: &str) -> Option<(String, String, &str)> {
    let rest = text.trim_start().strip_prefix(';')?;
    let (name, rest) = token(rest.trim_start());
    if name.is_empty() {
        return None;
    }
    let rest = rest.trim_start().strip_prefix('=')?;
    let (value, rest) = parameter_value(rest.trim_start())?;
    Some((name.to_ascii_lowercase(), value, rest))
}

/// `mime.ParseMediaType`. Parameters that are split or have a character set, which contain a star,
/// keep their names, so that no caller recognizes them.
pub fn parse_media_type(text: &str) -> Option<(String, HashMap<String, String>)> {
    let end = text.find(';').unwrap_or(text.len());
    let (media_type, mut rest) = text.split_at(end);
    let media_type = media_type.to_lowercase().trim().to_owned();
    let is_valid = match media_type.split_once('/') {
        Some((main, sub)) => is_token(main) && is_token(sub),
        None => is_token(&media_type),
    };
    if !is_valid {
        return None;
    }
    let mut parameters = HashMap::new();
    while !rest.trim_start().is_empty() {
        let Some((name, value, next)) = parameter(rest) else {
            if rest.trim() == ";" {
                break;
            }
            return None;
        };
        if parameters.get(&name).is_some_and(|other| *other != value) {
            return None;
        }
        parameters.insert(name, value);
        rest = next;
    }
    Some((media_type, parameters))
}

pub fn is_json(content_type: &str) -> bool {
    parse_media_type(content_type).is_some_and(|(media_type, _)| media_type == "application/json")
}

fn payload<const N: usize>(metadata: [(&str, String); N], data: Bytes) -> Payload {
    let metadata = metadata.into_iter();
    Payload {
        metadata: metadata
            .map(|(key, value)| (key.to_owned(), value.into()))
            .collect(),
        data,
        ..Default::default()
    }
}

/// The payload that some content stands for.
pub fn deserialize(mut header: ContentHeader, data: Bytes) -> Result<Payload, String> {
    // The transport takes care of these.
    header.remove("encoding");
    header.remove("length");
    let plain = |encoding: &str, data| payload([("encoding", encoding.to_owned())], data);
    let typed = |encoding: &str, message_type: &String, data| {
        let encoding = ("encoding", encoding.to_owned());
        payload([encoding, ("messageType", message_type.clone())], data)
    };
    if header.is_empty() && data.is_empty() {
        return Ok(plain("binary/null", data));
    }
    let media_type = header
        .get("type")
        .filter(|_| header.len() == 1)
        .and_then(|content_type| parse_media_type(content_type));
    if let Some((media_type, parameters)) = &media_type {
        let message_type = parameters.get("message-type").filter(|t| !t.is_empty());
        let format = parameters.get("format").map(String::as_str);
        match (media_type.as_str(), parameters.len(), message_type) {
            (TEMPORAL_PAYLOAD, ..) => {
                return Payload::decode(data)
                    .map_err(|e| format!("error deserializing using Proto3 encoding: {e}"));
            }
            ("application/json", 0, _) => return Ok(plain("json/plain", data)),
            ("application/json", 2, Some(message_type)) if format == Some("protobuf") => {
                return Ok(typed("json/protobuf", message_type, data));
            }
            ("application/x-protobuf", 1, Some(message_type)) => {
                return Ok(typed("binary/protobuf", message_type, data));
            }
            ("application/octet-stream", 0, _) => return Ok(plain("binary/plain", data)),
            _ => {}
        }
    }
    let mut payload = plain(UNKNOWN, data);
    let header = header.into_iter();
    payload
        .metadata
        .extend(header.map(|(key, value)| (key, value.into())));
    Ok(payload)
}

/// The content that a payload becomes.
pub fn serialize(payload: Option<&Payload>) -> (ContentHeader, Bytes) {
    let Some(payload) = payload else {
        return Default::default();
    };
    let metadata = |key: &str| {
        let value = payload.metadata.get(key);
        value
            .map(|value| String::from_utf8_lossy(value))
            .unwrap_or_default()
    };
    let message_type = metadata("messageType");
    let content_type = match (metadata("encoding").as_ref(), payload.metadata.len()) {
        (UNKNOWN, _) => {
            let entries = payload
                .metadata
                .iter()
                .filter(|(key, _)| *key != "encoding");
            let header = entries
                .map(|(key, value)| (key.clone(), String::from_utf8_lossy(value).into_owned()));
            return (header.collect(), payload.data.clone());
        }
        ("json/protobuf", 2) if !message_type.is_empty() => {
            let message_type = strconv::quote(&message_type);
            Some(format!(
                "application/json; format=protobuf; message-type={message_type}"
            ))
        }
        ("binary/protobuf", 2) if !message_type.is_empty() => {
            let message_type = strconv::quote(&message_type);
            Some(format!(
                "application/x-protobuf; message-type={message_type}"
            ))
        }
        ("json/plain", 1) => Some("application/json".to_owned()),
        ("binary/plain", 1) => Some("application/octet-stream".to_owned()),
        ("binary/null", 1) => None,
        _ => {
            let header = [("type".to_owned(), TEMPORAL_PAYLOAD.to_owned())];
            return (header.into(), payload.encode_to_vec().into());
        }
    };
    let header = content_type.map(|content_type| ("type".to_owned(), content_type));
    (header.into_iter().collect(), payload.data.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_media_types_like_go() {
        let parse = |text: &str| {
            let (media_type, parameters) = parse_media_type(text)?;
            let mut parameters: Vec<_> = parameters.into_iter().collect();
            parameters.sort();
            Some(format!("{media_type} {parameters:?}"))
        };
        assert_eq!(parse(" Application/JSON ;").unwrap(), "application/json []");
        assert_eq!(
            parse(r#"a/b; X="q\"\a;" ; y = z"#).unwrap(),
            r#"a/b [("x", "q\"\\a;"), ("y", "z")]"#
        );
        for invalid in [
            "",
            "a/",
            "a b",
            "a/b; x",
            "a/b; x=\"y",
            "a/b; x=1; x=2",
            "a/b c",
        ] {
            assert_eq!(parse(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn payloads_survive() {
        let entry = |key: &str, value: &str| (key.to_owned(), Bytes::from(value.to_owned()));
        for metadata in [
            vec![],
            vec![entry("encoding", "json/plain")],
            vec![entry("encoding", "binary/plain")],
            vec![
                entry("encoding", "json/protobuf"),
                entry("messageType", "a.B"),
            ],
            vec![
                entry("encoding", "binary/protobuf"),
                entry("messageType", "a.B"),
            ],
            vec![entry("encoding", "binary/protobuf")],
            vec![entry("encoding", "json/plain"), entry("other", "x")],
            vec![entry("encoding", UNKNOWN), entry("type", "text/plain")],
        ] {
            let payload = Payload {
                metadata: metadata.into_iter().collect(),
                data: Bytes::from_static(b"data"),
                ..Default::default()
            };
            let (header, data) = serialize(Some(&payload));
            assert_eq!(deserialize(header, data).unwrap(), payload);
        }
        let null = deserialize(ContentHeader::new(), Bytes::new()).unwrap();
        assert_eq!(null.metadata["encoding"], "binary/null");
        assert_eq!(serialize(Some(&null)), serialize(None));
    }
}
