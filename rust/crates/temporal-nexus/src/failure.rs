//! Failures of Nexus handlers and their Temporal form (`common/nexus/failure.go`).

use std::collections::BTreeMap;

use base64::{
    Engine,
    alphabet::URL_SAFE,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};
use bytes::Bytes;
use prost::Name;
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;
use temporal_common::go::json;
use temporal_persistence::serialization::json as protojson;
use temporal_proto::temporal::api::common::v1::{Payload, Payloads};
use temporal_proto::temporal::api::enums::v1::NexusHandlerErrorRetryBehavior as RetryBehavior;
use temporal_proto::temporal::api::failure::v1::{
    ApplicationFailureInfo, CanceledFailureInfo, Failure, NexusHandlerFailureInfo,
    failure::FailureInfo,
};

pub(crate) const HANDLER_ERROR: &str = "nexus.HandlerError";
pub(crate) const OPERATION_ERROR: &str = "nexus.OperationError";
/// Marks a failure that has no information but its cause.
pub(crate) const UNWRAP_ERROR: &str = "unwrap-error";

pub(crate) const FAILED: &str = "failed";
pub(crate) const CANCELED: &str = "canceled";

/// Like `base64.RawURLEncoding` of Go, which ignores surplus bits.
const BASE64: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    GeneralPurposeConfig::new()
        .with_decode_allow_trailing_bits(true)
        .with_decode_padding_mode(DecodePaddingMode::RequireNone),
);

/// A failure as Nexus transmits it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NexusFailure {
    #[serde(
        default,
        deserialize_with = "null_as_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub message: String,
    #[serde(
        default,
        deserialize_with = "null_as_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub stack_trace: String,
    /// Go tells apart whether this is missing or empty.
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub metadata: Option<BTreeMap<String, Option<String>>>,
    #[serde(
        default,
        deserialize_with = "even_null",
        skip_serializing_if = "Option::is_none"
    )]
    pub details: Option<Box<RawValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<Box<NexusFailure>>,
}

fn null_as_default<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

/// `null` is a value of its own here.
fn even_null<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Box<RawValue>>, D::Error> {
    Box::<RawValue>::deserialize(deserializer).map(Some)
}

fn is_none_or_empty(metadata: &Option<BTreeMap<String, Option<String>>>) -> bool {
    metadata.as_ref().is_none_or(BTreeMap::is_empty)
}

/// What Go writes for a raw value: without white space, and with the characters escaped that are
/// special in HTML.
fn compact(value: &RawValue) -> serde_json::Result<Box<RawValue>> {
    let mut out = String::with_capacity(value.get().len());
    let (mut in_string, mut is_escaped) = (false, false);
    for c in value.get().chars() {
        match c {
            ' ' | '\t' | '\r' | '\n' if !in_string => continue,
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                out.push_str(&format!("\\u{:04x}", u32::from(c)));
            }
            c => out.push(c),
        }
        if is_escaped {
            is_escaped = false;
        } else if c == '"' {
            in_string = !in_string;
        } else {
            is_escaped = in_string && c == '\\';
        }
    }
    RawValue::from_string(out)
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HandlerErrorDetails {
    #[serde(
        default,
        deserialize_with = "null_as_default",
        skip_serializing_if = "String::is_empty"
    )]
    r#type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retryable_override: Option<bool>,
    #[serde(
        default,
        deserialize_with = "null_as_default",
        skip_serializing_if = "String::is_empty"
    )]
    encoded_attributes: String,
}

#[derive(Default, Serialize, Deserialize)]
struct OperationErrorDetails {
    #[serde(
        default,
        deserialize_with = "null_as_default",
        skip_serializing_if = "String::is_empty"
    )]
    state: String,
}

impl NexusFailure {
    /// Decode an asynchronous completion. Older callers supply only the cause
    /// and carry the operation state in the RPC instead of an OperationError.
    pub fn completion_outcome(
        failure: temporal_proto::temporal::api::nexus::v1::Failure,
        state: String,
    ) -> Result<(String, Failure), String> {
        let original = Self::from_proto(failure)?;
        if original.r#type() == OPERATION_ERROR {
            Ok((
                original.operation_state()?,
                original.unwrapped().to_temporal()?,
            ))
        } else {
            Ok((state, original.to_temporal()?))
        }
    }

    fn from_proto(
        failure: temporal_proto::temporal::api::nexus::v1::Failure,
    ) -> Result<Self, String> {
        let details = if failure.details.is_empty() {
            None
        } else {
            Some(serde_json::from_slice(&failure.details).map_err(|e| e.to_string())?)
        };
        let metadata = (!failure.metadata.is_empty()).then(|| {
            failure
                .metadata
                .into_iter()
                .map(|(k, v)| (k, Some(v)))
                .collect()
        });
        Ok(Self {
            message: failure.message,
            stack_trace: failure.stack_trace,
            metadata,
            details,
            cause: failure
                .cause
                .map(|cause| Self::from_proto(*cause).map(Box::new))
                .transpose()?,
        })
    }

    /// Reads the body of a response, where `null` is an empty failure.
    pub fn from_json(body: &[u8]) -> Result<Self, String> {
        let failure: serde_json::Result<Option<Self>> = json::from_slice(body);
        let failure = failure.map_err(|error| error.to_string())?;
        Ok(failure.unwrap_or_default())
    }

    /// `metadata["type"]`.
    pub(crate) fn r#type(&self) -> &str {
        self.metadata("type")
    }

    fn metadata(&self, key: &str) -> &str {
        let value = self.metadata.as_ref().and_then(|all| all.get(key));
        value.and_then(Option::as_deref).unwrap_or_default()
    }

    /// `UnwrapFailure`.
    pub(crate) fn unwrapped(&self) -> &Self {
        match &self.cause {
            Some(cause) if self.metadata(UNWRAP_ERROR) == "true" => cause,
            _ => self,
        }
    }

    fn known(r#type: &str, message: &str, details: &impl Serialize, cause: Option<Self>) -> Self {
        let details = json::to_vec(details)
            .ok()
            .and_then(|json| String::from_utf8(json).ok())
            .and_then(|json| RawValue::from_string(json).ok());
        Self {
            message: message.to_owned(),
            stack_trace: String::new(),
            metadata: Some(BTreeMap::from([(
                "type".to_owned(),
                Some(r#type.to_owned()),
            )])),
            details,
            cause: cause.map(Box::new),
        }
    }

    /// Encode the cause carried by a Nexus completion, preserving nested Temporal details.
    pub fn from_temporal(failure: Failure) -> Result<Self, String> {
        fn convert(mut failure: Failure, depth: u8) -> Result<NexusFailure, String> {
            if depth > 32 {
                return Err("Nexus failure chain too deep".into());
            }
            let cause = failure
                .cause
                .as_deref()
                .map(|c| convert(c.clone(), depth + 1))
                .transpose()?;
            let message = std::mem::take(&mut failure.message);
            let stack_trace = std::mem::take(&mut failure.stack_trace);
            if let Some(FailureInfo::NexusHandlerFailureInfo(info)) = &failure.failure_info {
                let details = HandlerErrorDetails {
                    r#type: info.r#type.clone(),
                    retryable_override: match info.retry_behavior() {
                        RetryBehavior::Retryable => Some(true),
                        RetryBehavior::NonRetryable => Some(false),
                        _ => None,
                    },
                    encoded_attributes: failure
                        .encoded_attributes
                        .as_ref()
                        .map(protojson::encode)
                        .transpose()
                        .map_err(|e| e.to_string())?
                        .map(|v| BASE64.encode(v))
                        .unwrap_or_default(),
                };
                let mut body = NexusFailure::known(HANDLER_ERROR, &message, &details, cause);
                body.stack_trace = stack_trace;
                return Ok(body);
            }
            let details = protojson::encode(&failure).map_err(|e| e.to_string())?;
            Ok(NexusFailure {
                message,
                stack_trace,
                cause: cause.map(Box::new),
                metadata: Some([("type".into(), Some(Failure::full_name()))].into()),
                details: Some(serde_json::from_slice(&details).map_err(|e| e.to_string())?),
            })
        }
        convert(failure, 0)
    }

    pub fn handler_error(
        r#type: &str,
        retryable_override: Option<bool>,
        message: &str,
        cause: Option<Self>,
    ) -> Self {
        let details = HandlerErrorDetails {
            r#type: r#type.to_owned(),
            retryable_override,
            encoded_attributes: String::new(),
        };
        Self::known(HANDLER_ERROR, message, &details, cause)
    }

    pub(crate) fn operation_error(state: &str, message: &str, cause: Self) -> Self {
        let details = OperationErrorDetails {
            state: state.to_owned(),
        };
        let mut failure = Self::known(OPERATION_ERROR, message, &details, Some(cause));
        let metadata = failure.metadata.get_or_insert_default();
        metadata.insert(UNWRAP_ERROR.to_owned(), Some("true".to_owned()));
        failure
    }

    fn details<T: DeserializeOwned + Default>(&self, name: &str) -> Result<T, String> {
        let details = self.details.as_ref().map_or("", |details| details.get());
        let details: serde_json::Result<Option<T>> = json::from_slice(details.as_bytes());
        let details = details.map_err(|e| format!("failed to deserialize {name}: {e}"))?;
        Ok(details.unwrap_or_default())
    }

    /// The type and whether the handler said if the error is retryable.
    pub(crate) fn handler_error_details(&self) -> Result<(String, Option<bool>), String> {
        let details: HandlerErrorDetails = self.details("HandlerError")?;
        Ok((details.r#type, details.retryable_override))
    }

    pub(crate) fn operation_state(&self) -> Result<String, String> {
        let details: OperationErrorDetails = self.details("OperationError")?;
        Ok(details.state)
    }

    fn compacted(&self) -> serde_json::Result<Self> {
        Ok(Self {
            details: self.details.as_deref().map(compact).transpose()?,
            cause: match &self.cause {
                Some(cause) => Some(Box::new(cause.compacted()?)),
                None => None,
            },
            // Go has no `null` in a map of strings.
            metadata: self.metadata.as_ref().map(|metadata| {
                let entries = metadata.iter();
                entries
                    .map(|(key, value)| (key.clone(), Some(value.clone().unwrap_or_default())))
                    .collect()
            }),
            ..self.clone()
        })
    }

    /// An application failure that keeps the original failure in its details.
    fn to_application_failure(&self) -> Result<FailureInfo, String> {
        let is_plain = is_none_or_empty(&self.metadata) && self.details.is_none();
        let details = if is_plain {
            None
        } else {
            let failed = |error| format!("failed to serialize Nexus failure: {error}");
            let mut failure = self.compacted().map_err(failed)?;
            failure.message.clear();
            failure.stack_trace.clear();
            let encoding = Bytes::from_static(b"json/plain");
            let payload = Payload {
                metadata: [("encoding".to_owned(), encoding)].into(),
                data: json::to_vec(&failure).map_err(failed)?.into(),
                ..Default::default()
            };
            Some(Payloads {
                payloads: vec![payload],
            })
        };
        Ok(FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: "NexusFailure".to_owned(),
                details,
                ..Default::default()
            },
        ))
    }

    /// `NexusFailureToTemporalFailure`.
    pub fn to_temporal(&self) -> Result<Failure, String> {
        let mut failure = Failure::default();
        match self.r#type() {
            _ if self.metadata.is_none() => {
                if self.details.is_some() {
                    failure.failure_info = Some(self.to_application_failure()?);
                }
            }
            name if name == Failure::full_name() => {
                let details = self.details.as_ref().map_or("", |details| details.get());
                let decoded = protojson::decode(details.as_bytes(), true);
                failure = decoded.map_err(|error| error.to_string())?;
            }
            OPERATION_ERROR => {
                failure.failure_info = Some(if self.operation_state()? == CANCELED {
                    FailureInfo::CanceledFailureInfo(CanceledFailureInfo::default())
                } else {
                    FailureInfo::ApplicationFailureInfo(ApplicationFailureInfo {
                        r#type: "OperationError".to_owned(),
                        non_retryable: true,
                        ..Default::default()
                    })
                });
            }
            HANDLER_ERROR => {
                let details: HandlerErrorDetails = self.details("HandlerError")?;
                let retry_behavior = match details.retryable_override {
                    None => RetryBehavior::Unspecified,
                    Some(true) => RetryBehavior::Retryable,
                    Some(false) => RetryBehavior::NonRetryable,
                };
                if !details.encoded_attributes.is_empty() {
                    let attributes = BASE64.decode(&details.encoded_attributes).map_err(|e| {
                        format!("failed to decode base64 HandlerError attributes: {e}")
                    })?;
                    let attributes = protojson::decode(&attributes, false).map_err(|e| {
                        format!("failed to deserialize HandlerError attributes: {e}")
                    })?;
                    failure.encoded_attributes = Some(attributes);
                }
                failure.failure_info = Some(FailureInfo::NexusHandlerFailureInfo(
                    NexusHandlerFailureInfo {
                        r#type: details.r#type,
                        retry_behavior: retry_behavior as i32,
                    },
                ));
            }
            _ => failure.failure_info = Some(self.to_application_failure()?),
        }
        failure.message.clone_from(&self.message);
        failure.stack_trace.clone_from(&self.stack_trace);
        if let Some(cause) = &self.cause {
            failure.cause = Some(Box::new(cause.to_temporal()?));
        }
        Ok(failure)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(json: &str) -> NexusFailure {
        NexusFailure::from_json(json.as_bytes()).unwrap()
    }

    #[test]
    fn keeps_unknown_failures_in_details() {
        let failure = read(
            r#"{"message": "m", "stackTrace": null, "metadata": {"k": "v"},
                "details": {"a b": [1, "<\" x"]}, "cause": {"message": "c", "details": null}}"#,
        );
        let converted = failure.to_temporal().unwrap();
        let details = |failure: &Failure| match &failure.failure_info {
            Some(FailureInfo::ApplicationFailureInfo(info)) => {
                assert_eq!(
                    (info.r#type.as_str(), info.non_retryable),
                    ("NexusFailure", false)
                );
                let payload = &info.details.as_ref().unwrap().payloads[0];
                String::from_utf8(payload.data.to_vec()).unwrap()
            }
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(converted.message, "m");
        assert_eq!(
            details(&converted),
            r#"{"metadata":{"k":"v"},"details":{"a b":[1,"\u003c\" x"]},"cause":{"message":"c","details":null}}"#
        );
        assert_eq!(
            details(converted.cause.as_ref().unwrap()),
            r#"{"details":null}"#
        );
    }

    #[test]
    fn plain_failures_have_no_details() {
        for json in [r#"{"message":"m"}"#, r#"{"message":"m","metadata":null}"#] {
            assert_eq!(read(json).to_temporal().unwrap().failure_info, None);
        }
        assert!(read("null").message.is_empty());
        assert!(NexusFailure::from_json(b"").is_err());
    }

    #[test]
    fn reads_temporal_failures() {
        let json = r#"{"message":"m","metadata":{"type":"temporal.api.failure.v1.Failure"},
            "details":{"source":"S","message":"other","terminatedFailureInfo":{},"new":1}}"#;
        let failure = read(json).to_temporal().unwrap();
        assert_eq!(
            (failure.message.as_str(), failure.source.as_str()),
            ("m", "S")
        );
        assert!(matches!(
            failure.failure_info,
            Some(FailureInfo::TerminatedFailureInfo(_))
        ));
    }
}
