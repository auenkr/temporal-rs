//! Read Go SDK LocalActivity events without translating or mutating the history.
//! Core records a distinct core_local_activity marker with different JSON fields.

use anyhow::{Context, ensure};
use prost::{Message, Name};
use serde::Deserialize;
use temporal_common::payload::{ENCODING, encoding};
use temporal_proto::temporal::{
    api::{common::v1::Payload, failure::v1::Failure, history::v1::MarkerRecordedEventAttributes},
    server::api::schedule::v1::StartWorkflowResponse,
};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Metadata {
    #[serde(rename = "ActivityID")]
    pub activity_id: String,
    pub activity_type: String,
    pub replay_time: String,
    pub attempt: i32,
    pub backoff: i64,
}

pub enum Outcome<'a> {
    Completed(Option<&'a Payload>),
    Failed(&'a Failure),
}

pub struct LocalActivity<'a> {
    pub metadata: Metadata,
    pub outcome: Outcome<'a>,
}

impl<'a> LocalActivity<'a> {
    pub fn read(event: &'a MarkerRecordedEventAttributes) -> anyhow::Result<Self> {
        ensure!(
            event.marker_name == "LocalActivity",
            "not a Go local activity"
        );
        let data = event.details.get("data").context("missing marker data")?;
        let [metadata] = data.payloads.as_slice() else {
            anyhow::bail!("expected one marker data payload");
        };
        ensure!(
            metadata.metadata.get(ENCODING).map(Vec::as_slice) == Some(encoding::JSON.as_bytes()),
            "expected JSON marker metadata"
        );
        let metadata: Metadata = serde_json::from_slice(&metadata.data)?;
        ensure!(
            !metadata.activity_id.is_empty() && metadata.attempt > 0,
            "invalid activity identity or attempt"
        );
        let outcome = if let Some(failure) = event.failure.as_ref() {
            Outcome::Failed(failure)
        } else {
            let result = match event.details.get("result") {
                None => None,
                Some(values) => {
                    let [value] = values.payloads.as_slice() else {
                        anyhow::bail!("expected one local activity result");
                    };
                    Some(value)
                }
            };
            Outcome::Completed(result)
        };
        Ok(Self { metadata, outcome })
    }

    pub fn start_result(&self) -> anyhow::Result<StartWorkflowResponse> {
        ensure!(
            self.metadata.activity_type == "StartWorkflow",
            "unexpected activity type"
        );
        let Outcome::Completed(Some(result)) = &self.outcome else {
            anyhow::bail!("missing successful StartWorkflow response");
        };
        if let Some(name) = result.metadata.get(temporal_common::payload::MESSAGE_TYPE) {
            ensure!(
                name.as_slice() == StartWorkflowResponse::full_name().as_bytes(),
                "wrong response type"
            );
        }
        let wire = result
            .metadata
            .get(ENCODING)
            .context("missing result encoding")?;
        if wire.as_slice() == encoding::PROTO_JSON.as_bytes() {
            return Ok(temporal_persistence::serialization::json::decode(
                &result.data,
                false,
            )?);
        }
        ensure!(
            wire.as_slice() == encoding::PROTO.as_bytes(),
            "expected protobuf result"
        );
        Ok(StartWorkflowResponse::decode(result.data.as_slice())?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_common::payload::{encode, payloads};

    #[test]
    fn retryable_marker_preserves_failure_and_nanoseconds() {
        let metadata = encode(&serde_json::json!({
            "ActivityID": "17", "ActivityType": "StartWorkflow",
            "ReplayTime": "2026-02-01T02:03:04.000000123Z",
            "Attempt": 3, "Backoff": 12_000_000_001_i64
        }))
        .unwrap();
        let mut event = MarkerRecordedEventAttributes {
            marker_name: "LocalActivity".into(),
            details: [("data".to_owned(), payloads([metadata]))].into(),
            failure: Some(Failure {
                message: "unavailable".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let marker = LocalActivity::read(&event).unwrap();
        assert_eq!(marker.metadata.attempt, 3);
        assert_eq!(marker.metadata.backoff, 12_000_000_001);
        assert!(marker.start_result().is_err());
        assert!(matches!(marker.outcome, Outcome::Failed(f) if f.message == "unavailable"));
        event.marker_name = "core_local_activity".into();
        assert!(LocalActivity::read(&event).is_err());
    }
}
