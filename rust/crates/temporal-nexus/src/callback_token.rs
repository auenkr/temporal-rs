//! Tokens in the header of callbacks, which say what a completed operation belongs to
//! (`common/nexus/callback_token.go`).

use base64::{
    Engine,
    alphabet::URL_SAFE,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};
use prost::Message;
use serde::Deserialize;
use temporal_common::error::ServiceError;
use temporal_proto::temporal::server::api::{
    persistence::v1::ChasmComponentRef, token::v1::NexusOperationCompletion,
};

/// The only supported version.
pub const TOKEN_VERSION: i64 = 1;

/// Like `base64.URLEncoding` of Go, which ignores surplus bits.
const BASE64: GeneralPurpose = GeneralPurpose::new(
    &URL_SAFE,
    GeneralPurposeConfig::new()
        .with_decode_allow_trailing_bits(true)
        .with_decode_padding_mode(DecodePaddingMode::RequireCanonical),
);

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct CallbackToken {
    #[serde(rename = "v", default)]
    pub version: i64,
    /// An encoded [`NexusOperationCompletion`].
    #[serde(rename = "d", default)]
    pub data: String,
}

pub fn encode(completion: &NexusOperationCompletion) -> String {
    let data = BASE64.encode(completion.encode_to_vec());
    // The data needs no escaping in JSON.
    format!(r#"{{"v":{TOKEN_VERSION},"d":"{data}"}}"#)
}

/// Reads the outer layer of a token.
pub fn decode(token: &str) -> Result<CallbackToken, ServiceError> {
    let token: CallbackToken =
        serde_json::from_str(token).map_err(|e| ServiceError::unknown(e.to_string()))?;
    if token.version != TOKEN_VERSION {
        return Err(ServiceError::invalid_argument(format!(
            "unsupported token version: {}",
            token.version
        )));
    }
    Ok(token)
}

impl CallbackToken {
    /// The completion, which refers either to a component or to a state machine of a workflow.
    pub fn completion(&self) -> Result<NexusOperationCompletion, ServiceError> {
        let bytes = BASE64
            .decode(&self.data)
            .map_err(|e| ServiceError::unknown(e.to_string()))?;
        let completion = NexusOperationCompletion::decode(bytes.as_slice())
            .map_err(|e| ServiceError::unknown(e.to_string()))?;
        let fields = [
            !completion.namespace_id.is_empty(),
            !completion.workflow_id.is_empty(),
            !completion.run_id.is_empty(),
            completion.r#ref.is_some(),
        ];
        let component = !completion.component_ref.is_empty();
        if component && fields.contains(&true) {
            return Err(ServiceError::invalid_argument(
                "callback token contains both HSM and CHASM fields",
            ));
        }
        if !component && fields.contains(&false) {
            return Err(ServiceError::invalid_argument(
                "callback token must contain either all HSM fields or a component ref",
            ));
        }
        Ok(completion)
    }
}

/// The execution that a completion is for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletionTarget {
    pub namespace_id: String,
    pub business_id: String,
    pub run_id: String,
}

impl CompletionTarget {
    pub fn new(completion: &NexusOperationCompletion) -> Result<Self, ServiceError> {
        if completion.component_ref.is_empty() {
            return Ok(Self {
                namespace_id: completion.namespace_id.clone(),
                business_id: completion.workflow_id.clone(),
                run_id: completion.run_id.clone(),
            });
        }
        let component = ChasmComponentRef::decode(&*completion.component_ref)
            .map_err(|e| ServiceError::unknown(e.to_string()))?;
        Ok(Self {
            namespace_id: component.namespace_id,
            business_id: component.business_id,
            run_id: component.run_id,
        })
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::error::ErrorKind;
    use temporal_proto::temporal::server::api::persistence::v1::StateMachineRef;

    use super::*;

    fn component() -> NexusOperationCompletion {
        NexusOperationCompletion {
            component_ref: b"component-ref".as_slice().into(),
            ..Default::default()
        }
    }

    fn state_machine() -> NexusOperationCompletion {
        NexusOperationCompletion {
            namespace_id: "ns-id".into(),
            workflow_id: "wf-id".into(),
            run_id: "run-id".into(),
            r#ref: Some(StateMachineRef::default()),
            ..Default::default()
        }
    }

    #[test]
    fn decodes_completions() {
        for completion in [component(), state_machine()] {
            let token = decode(&encode(&completion)).unwrap();
            assert_eq!(token.completion().unwrap(), completion);
        }
    }

    #[test]
    fn rejects_incomplete_and_mixed_completions() {
        let both = "callback token contains both HSM and CHASM fields";
        let neither = "callback token must contain either all HSM fields or a component ref";
        let mixed = |change: fn(&mut NexusOperationCompletion)| {
            let mut completion = component();
            change(&mut completion);
            completion
        };
        for (completion, message) in [
            (mixed(|c| c.namespace_id = "ns-id".into()), both),
            (mixed(|c| c.workflow_id = "wf-id".into()), both),
            (mixed(|c| c.run_id = "run-id".into()), both),
            (mixed(|c| c.r#ref = Some(StateMachineRef::default())), both),
            (NexusOperationCompletion::default(), neither),
        ] {
            let error = decode(&encode(&completion)).unwrap().completion();
            let error = error.unwrap_err();
            assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
            assert_eq!(error.message(), message);
        }
    }

    #[test]
    fn rejects_other_versions() {
        for (token, message) in [
            (r#"{"v":2,"d":""}"#, "unsupported token version: 2"),
            ("{}", "unsupported token version: 0"),
        ] {
            assert_eq!(decode(token).unwrap_err().message(), message);
        }
        assert!(decode("token").is_err());
    }

    #[test]
    fn finds_the_target() {
        let expected = CompletionTarget {
            namespace_id: "ns-id".into(),
            business_id: "wf-id".into(),
            run_id: "run-id".into(),
        };
        assert_eq!(CompletionTarget::new(&state_machine()).unwrap(), expected);
        let reference = ChasmComponentRef {
            namespace_id: "ns-id".into(),
            business_id: "wf-id".into(),
            run_id: "run-id".into(),
            ..Default::default()
        };
        let completion = NexusOperationCompletion {
            component_ref: reference.encode_to_vec().into(),
            ..Default::default()
        };
        assert_eq!(CompletionTarget::new(&completion).unwrap(), expected);
    }
}
