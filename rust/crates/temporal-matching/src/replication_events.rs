//! Matching phases of the namespace lifecycle event. No user data payloads are logged.
pub(crate) mod summary;
use crate::error::Error;

#[derive(Default)]
pub(crate) struct WriteObservation {
    pub stage: &'static str,
    pub fields: Value,
}
impl WriteObservation {
    pub fn owner(&mut self, error: Option<&Error>) {
        self.owner_status(error.map_or(tonic::Code::Ok, Error::code));
    }

    fn owner_status(&mut self, status: tonic::Code) {
        let code = code_name(status);
        self.fields["owner_rpc_status"] = json!(code);
        self.fields["owner_rpc_outcome"] = json!(match code {
            "OK" => "acknowledged",
            "Canceled" | "DeadlineExceeded" | "Unavailable" | "Unknown" | "Internal" => "unknown",
            _ => "failed",
        });
    }
}

use serde_json::{Value, json};
use temporal_common::error::code_name;
use temporal_persistence::manager::task::UserDataUpdateOutcome;
use temporal_proto::temporal::server::api::matchingservice::v1::TaskQueueUserDataReplicationInfo as Info;

pub(crate) fn root_info(
    enabled: bool,
    source: Option<&Info>,
    cluster: &str,
    host: &str,
) -> Option<Info> {
    enabled.then(|| {
        let mut info = source.cloned().unwrap_or_else(|| Info {
            target_cluster: cluster.to_owned(),
            ..Default::default()
        });
        info.call_id = uuid::Uuid::new_v4().to_string();
        host.clone_into(&mut info.root_host);
        info
    })
}

fn details(info: &Info, queue: &str) -> Value {
    let mut value = json!({"task_queue": queue, "target_cluster": info.target_cluster});
    if !info.delivery_id.is_empty() {
        value["source_cluster"] = json!(info.source_cluster);
        value["source_task_id"] = json!(info.source_task_id);
        value["delivery_id"] = json!(info.delivery_id);
        value["worker_attempt"] = json!(info.worker_attempt);
    }
    if !info.call_id.is_empty() {
        value["call_id"] = json!(info.call_id);
        value["root_host"] = json!(info.root_host);
    }
    value
}

pub(crate) fn root_apply(
    info: &Info,
    namespace_id: &str,
    queue: &str,
    stage: &str,
    write: WriteObservation,
    merge: Value,
    error: Option<&Error>,
) {
    let mut details = details(info, queue);
    for fields in [write.fields, merge] {
        if let Value::Object(map) = fields {
            details.as_object_mut().unwrap().extend(map);
        }
    }
    if let Some(err) = error {
        details["outcome"] = json!("failed");
        details["failure_stage"] = json!(stage);
        details["error_code"] = json!(code_name(err.code()));
        let message = err.to_string();
        details["error_message"] = json!(&message[..message.floor_char_boundary(512)]);
    } else {
        details["outcome"] = json!("acknowledged");
    }
    tracing::info!(phase = "task_queue_user_data_root_apply", namespace = info.namespace, namespace_id, details = %details, "namespace_lifecycle");
}

fn write_details(
    info: &Info,
    queue: &str,
    version: i64,
    overwritten: bool,
    status: &UserDataUpdateOutcome,
) -> Value {
    let mut details = details(info, queue);
    details["expected_storage_version"] = json!(version);
    details["outcome"] = if overwritten {
        json!("overwritten_in_batch")
    } else if status.applied {
        details["committed_storage_version"] = json!(version.wrapping_add(1));
        json!("committed")
    } else if status.conflicting {
        if let Some(observed) = status.conflict_version.filter(|v| *v >= 0) {
            details["observed_storage_version"] = json!(observed);
        }
        json!("conditional_write_conflict")
    } else {
        json!("unknown")
    };
    details
}

pub(crate) fn target_write(
    info: &Info,
    namespace_id: &str,
    queue: &str,
    version: i64,
    overwritten: bool,
    status: &UserDataUpdateOutcome,
) {
    let details = write_details(info, queue, version, overwritten, status);
    tracing::info!(phase = "task_queue_user_data_target_write", namespace = info.namespace, namespace_id, details = %details, "namespace_lifecycle");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matching_telemetry_owner_status() {
        let mut trace = WriteObservation::default();
        trace.owner(None);
        assert_eq!(trace.fields["owner_rpc_outcome"], "acknowledged");
        if let Ok(path) = std::env::var("MATCHING_REFERENCE") {
            let cases: Vec<Value> =
                serde_json::from_slice(&std::fs::read(format!("{path}.owner")).unwrap()).unwrap();
            assert_eq!(cases.len(), 17);
            for (code, expected) in (0..=16).zip(cases) {
                trace.owner_status(tonic::Code::from_i32(code));
                assert_eq!(trace.fields, expected);
            }
        }
    }

    #[test]
    fn matching_telemetry_replication_correlation_and_batch() {
        let source = Info {
            delivery_id: "delivery".into(),
            worker_attempt: 1,
            ..Default::default()
        };
        assert!(root_info(false, Some(&source), "cluster", "host").is_none());
        let next = || root_info(true, Some(&source), "cluster", "host").unwrap();
        let first = next();
        assert_ne!(first.call_id, next().call_id);
        assert!(source.call_id.is_empty());
        assert_eq!(first.delivery_id, "delivery");
        assert_eq!(
            root_info(true, None, "cluster", "host")
                .unwrap()
                .target_cluster,
            "cluster"
        );
        let mut status = UserDataUpdateOutcome::default();
        let observe = |overwritten, s: &UserDataUpdateOutcome| {
            write_details(&first, "q", 392, overwritten, s)
        };
        assert_eq!(observe(false, &status)["outcome"], "unknown");
        status.applied = true;
        assert_eq!(observe(true, &status)["outcome"], "overwritten_in_batch");
        assert!(
            observe(true, &status)
                .get("committed_storage_version")
                .is_none()
        );
        assert_eq!(observe(false, &status)["committed_storage_version"], 393);
        status.applied = false;
        status.conflicting = true;
        status.conflict_version = Some(395);
        assert_eq!(observe(false, &status)["observed_storage_version"], 395);
    }
}
