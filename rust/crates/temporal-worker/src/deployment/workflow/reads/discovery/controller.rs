//! The optional controller publishes a JSON description independently of version state.
use super::*;
use serde::Deserialize;
use std::collections::BTreeMap;
use temporal_proto::temporal::api::{
    common::v1::{Payload, Payloads},
    compute::v1::{ComputeConfigScalingGroup, ComputeProvider, ComputeScaler},
};

impl VersionDiscovery {
    pub(super) async fn controller(
        &self,
        id: String,
    ) -> Result<Option<ComputeConfig>, ServiceError> {
        let request = history::QueryWorkflowRequest {
            namespace_id: self.namespace_id.clone(),
            request: Some(QueryWorkflowRequest {
                namespace: self.namespace.clone(),
                execution: Some(WorkflowExecution {
                    workflow_id: format!("temporal-sys-worker-controller-instance:{id}"),
                    ..Default::default()
                }),
                query: Some(WorkflowQuery {
                    query_type: "describe-wci".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };
        let reply = self.history.query_workflow(tonic::Request::new(request));
        let response = match reply.await {
            Ok(reply) => reply.into_inner().response.unwrap_or_default(),
            Err(status) if status.code() == tonic::Code::NotFound => return Ok(None),
            Err(status) => return Err(status.into()),
        };
        if let Some(rejected) = response.query_rejected {
            return Err(ServiceError::internal(format!(
                "describe controller query rejected with status {:?}",
                rejected.status()
            )));
        }
        let result = response
            .query_result
            .ok_or_else(|| ServiceError::internal("Did not receive controller info"))?;
        compute_config(&result)
    }
}

#[derive(Default, Deserialize)]
struct Description {
    spec: Option<Spec>,
}

#[derive(Deserialize)]
struct Spec {
    scaling_group_specs: Option<BTreeMap<String, Group>>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Group {
    task_types: Option<Vec<i32>>,
    region_ids: Option<Vec<String>>,
    compute: Provider,
    scaling: Option<Provider>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Provider {
    #[serde(alias = "scaling_algorithm")]
    provider_type: String,
    config: Option<serde_json::Value>,
}

fn details(value: Option<serde_json::Value>) -> Result<Option<Payload>, ServiceError> {
    value
        .map(|v| {
            temporal_persistence::serialization::json::decode(v.to_string().as_bytes(), true)
                .map_err(|e| ServiceError::unknown(e.to_string()))
        })
        .transpose()
}

fn compute_config(payloads: &Payloads) -> Result<Option<ComputeConfig>, ServiceError> {
    let description: Description = value::from_json(value::first(Some(payloads)))
        .map_err(|e| ServiceError::unknown(e.to_string()))?;
    let Some(groups) = description
        .spec
        .and_then(|s| s.scaling_group_specs)
        .filter(|g| !g.is_empty())
    else {
        return Ok(None);
    };
    let mut config = ComputeConfig::default();
    for (name, group) in groups {
        let scaler = match group.scaling {
            None => None,
            Some(s) => Some(ComputeScaler {
                r#type: s.provider_type,
                details: details(s.config)?,
            }),
        };
        config.scaling_groups.insert(
            name,
            ComputeConfigScalingGroup {
                task_queue_types: group.task_types.unwrap_or_default(),
                region_ids: group.region_ids.unwrap_or_default(),
                provider: Some(ComputeProvider {
                    r#type: group.compute.provider_type,
                    details: details(group.compute.config)?,
                    ..Default::default()
                }),
                scaler,
            },
        );
    }
    Ok(Some(config))
}
