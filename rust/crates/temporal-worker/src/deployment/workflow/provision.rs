//! Isolated controller client for disposable deployment tests only.
use super::*;
use crate::deployment::*;
use serde_json::{Value as Json, json};
use temporal_proto::temporal::{
    api::{
        compute::v1::{ComputeConfigScalingGroupSummary, ComputeConfigSummary},
        update::v1::outcome::Value,
    },
    server::api::{
        deployment::v1::{
            DeleteWorkerControllerInstanceInput, UpdateWorkerControllerInstanceInput,
        },
        historyservice::v1::{
            execute_multi_operation_response::response::Response,
            history_service_server::HistoryService,
        },
    },
};
use temporal_worker_versioning::{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX, version as versions};

pub(super) const SCALE: &str = "UpdateWorkerControllerInstance";
const UPDATE: &str = "UpdateWorkerControllerInstanceFromDeployment";
pub(super) const DELETE: &str = "DeleteWorkerControllerInstanceFromDeployment";

fn invalid(e: impl ToString) -> Error {
    Error::application(e.to_string(), "errInvalidComputeConfig", true)
}

/// Bind only the provisioning parent and its three activities. No server selector uses this.
pub fn register_test_provisioning(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    namespace: String,
    ns_id: String,
) -> Result<(), String> {
    if !namespace
        .strip_prefix("evals-deployment-")
        .is_some_and(|suffix| uuid::Uuid::parse_str(suffix).is_ok())
        || uuid::Uuid::parse_str(&ns_id).is_err()
    {
        return Err("expected disposable deployment namespace".into());
    }
    register_provisioning_parent(registry, || 2);
    creation::register_version_start(registry, history.clone(), ns_id.clone(), 1000);
    for action in [UPDATE, DELETE] {
        let history = history.clone();
        let namespace = namespace.clone();
        let ns_id = ns_id.clone();
        registry.activity(action, move |ctx, input| {
            dispatch(
                ctx,
                input,
                action,
                history.clone(),
                namespace.clone(),
                ns_id.clone(),
            )
        });
    }
    Ok(())
}

/// Also bind the isolated version workflow. The controller remains on the Go worker.
#[cfg(feature = "sdk")]
pub fn register_test_scaling(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    namespace: String,
    ns_id: String,
    client: temporalio_client::Client,
) -> Result<(), String> {
    register_test_provisioning(registry, history.clone(), namespace.clone(), ns_id.clone())?;
    register_status(registry, client);
    registry.workflow(VERSION_WORKFLOW_TYPE, |ctx, input| {
        super::version::run(
            ctx,
            input,
            || 2,
            DrainageSettings {
                signal_demotion: false,
                grace_ns: || 180_000_000_000,
                refresh_ns: || 300_000_000_000,
            },
            super::version::Mode::TestScaling,
        )
    });
    registry.activity(SCALE, move |ctx, input| {
        dispatch(
            ctx,
            input,
            SCALE,
            history.clone(),
            namespace.clone(),
            ns_id.clone(),
        )
    });
    Ok(())
}

async fn dispatch(
    ctx: temporal_workflow::ActivityContext,
    input: Option<Payloads>,
    action: &'static str,
    history: Arc<dyn HistoryService>,
    namespace: String,
    ns_id: String,
) -> Result<Option<Payloads>, Error> {
    if ctx.info.namespace != namespace {
        return Err(invalid("unexpected namespace"));
    }
    let (version, identity, method, args) = if action == UPDATE || action == SCALE {
        let req = decode::<UpdateWorkerControllerInstanceInput>(input.as_ref()).map_err(invalid)?;
        let args = if action == SCALE {
            scaling_args(&req)?
        } else {
            update_args(&req)?
        };
        (
            req.version,
            req.identity,
            "update-worker-controller-instance",
            args,
        )
    } else {
        let req = decode::<DeleteWorkerControllerInstanceInput>(input.as_ref()).map_err(invalid)?;
        let args = json!({"identity":req.identity});
        (
            req.version,
            req.identity,
            "delete-worker-controller-instance",
            args,
        )
    };
    let v = version.ok_or_else(|| invalid("missing controller version"))?;
    let expected = if action == SCALE {
        format!(
            "{}:{}:{}",
            temporal_worker_versioning::WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX,
            v.deployment_name,
            v.build_id
        )
    } else {
        format!(
            "{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{}",
            v.deployment_name
        )
    };
    if ctx.info.workflow_execution.workflow_id != expected {
        return Err(invalid("unexpected deployment workflow"));
    }
    versions::validate_field(versions::DEPLOYMENT_NAME_FIELD, &v.deployment_name, 1000)
        .map_err(invalid)?;
    versions::validate_field(versions::BUILD_ID_FIELD, &v.build_id, 1000).map_err(invalid)?;
    let id = uuid::Uuid::new_v4().to_string();
    let workflow_id = format!(
        "temporal-sys-worker-controller-instance:{}:{}",
        v.deployment_name, v.build_id
    );
    let update = api::UpdateWorkflowExecutionRequest {
        namespace: namespace.clone(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: workflow_id.clone(),
            ..Default::default()
        }),
        request: Some(Request {
            meta: Some(Meta {
                update_id: id.clone(),
                identity: identity.clone(),
            }),
            input: Some(Input {
                name: method.into(),
                args: Some(value::single(value::json(&args))),
                ..Default::default()
            }),
            ..Default::default()
        }),
        wait_policy: Some(WaitPolicy {
            lifecycle_stage: UpdateWorkflowExecutionLifecycleStage::Completed as i32,
        }),
        ..Default::default()
    };
    let start=(action!=DELETE).then(||{
                    let args=json!({"namespace_name":namespace,"namespace_id":ns_id,"deployment_name":v.deployment_name,"build_id":v.build_id,"state":null});
                    let mut start=start_workflow(&namespace,workflow_id,"temporal-sys-worker-controller-instance-workflow",&identity,&id,value::single(value::json(&args)));
                    start.priority=None;
                    start.search_attributes=Some(SearchAttributes{indexed_fields:[(TEMPORAL_NAMESPACE_DIVISION.into(),encode_keyword("TemporalWorkerControllerInstance"))].into()});
                    update_with_start(&ns_id,start,update.clone())
                });
    let request = history::UpdateWorkflowExecutionRequest {
        namespace_id: ns_id,
        request: Some(update),
    };
    loop {
        let rpc = async {
            if let Some(start) = &start {
                history
                    .execute_multi_operation(tonic::Request::new(start.clone()))
                    .await
                    .map(|r| {
                        r.into_inner()
                            .responses
                            .into_iter()
                            .find_map(|r| match r.response {
                                Some(Response::UpdateWorkflow(u)) => u.response,
                                _ => None,
                            })
                    })
            } else {
                history
                    .update_workflow_execution(tonic::Request::new(request.clone()))
                    .await
                    .map(|r| r.into_inner().response)
            }
        };
        let result =
            tokio::select! {()=ctx.cancel.cancelled()=>return Err(Error::canceled(None)),r=rpc=>r};
        let response = match result {
            Err(e) if action == DELETE && e.code() == tonic::Code::NotFound => return Ok(None),
            Err(e) => return Err(crate::service_error(&e.into())),
            Ok(r) => r.ok_or_else(|| invalid("missing controller update response"))?,
        };
        if response.stage() != UpdateWorkflowExecutionLifecycleStage::Completed {
            continue;
        }
        return match response.outcome.and_then(|o| o.value) {
            Some(Value::Success(_)) if action == DELETE => Ok(None),
            Some(Value::Success(payloads)) => summary(&payloads),
            Some(Value::Failure(f)) => {
                use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
                if matches!(f.failure_info,Some(FailureInfo::ApplicationFailureInfo(ref info)) if info.r#type=="InvalidArgument")
                {
                    Err(invalid(f.message))
                } else {
                    Err(Error::application(f.message, "Internal", false))
                }
            }
            None => Err(invalid("missing controller outcome")),
        };
    }
}

fn scaling_args(req: &UpdateWorkerControllerInstanceInput) -> Result<Json, Error> {
    let mut unmasked = req.clone();
    for group in unmasked.upsert_scaling_groups.values_mut() {
        if let Some(mask) = group.update_mask.take()
            && mask.paths != ["provider.details"]
        {
            return Err(invalid("only test provider details can be changed"));
        }
    }
    unmasked.remove_scaling_groups.clear();
    let mut args = if unmasked.upsert_scaling_groups.is_empty() {
        if req.remove_scaling_groups.is_empty() {
            return Err(invalid("missing scaling update"));
        }
        json!({"identity":req.identity,"upsert_scaling_groups":{},"remove_scaling_groups":null})
    } else {
        update_args(&unmasked)?
    };
    for (name, group) in &req.upsert_scaling_groups {
        if let Some(mask) = &group.update_mask {
            args["upsert_scaling_groups"][name]["update_mask"] = json!(mask.paths);
        }
    }
    if !req.remove_scaling_groups.is_empty() {
        args["remove_scaling_groups"] = json!(req.remove_scaling_groups);
    }
    Ok(args)
}

fn update_args(req: &UpdateWorkerControllerInstanceInput) -> Result<Json, Error> {
    if !req.remove_scaling_groups.is_empty() || req.upsert_scaling_groups.is_empty() {
        return Err(invalid("expected initial scaling groups"));
    }
    let mut groups = BTreeMap::new();
    for (name, update) in &req.upsert_scaling_groups {
        let g = update
            .scaling_group
            .as_ref()
            .ok_or_else(|| invalid("missing group"))?;
        let provider = g
            .provider
            .as_ref()
            .ok_or_else(|| invalid("missing provider"))?;
        let scaler = g.scaler.as_ref().ok_or_else(|| invalid("missing scaler"))?;
        if update.update_mask.is_some()
            || provider.r#type != "test-invoke"
            || !provider.nexus_endpoint.is_empty()
            || scaler.r#type != "no-sync"
            || scaler.details.is_some()
        {
            return Err(invalid("expected local test provider and no-sync scaler"));
        }
        let mut compute = json!({"provider_type":provider.r#type});
        if let Some(details) = &provider.details {
            compute["config"] = serde_json::from_slice(
                &temporal_persistence::serialization::json::encode(details).map_err(invalid)?,
            )
            .map_err(invalid)?;
        }
        let mut spec = json!({"task_types":g.task_queue_types,"compute":compute,"scaling":{"scaling_algorithm":scaler.r#type}});
        if !g.region_ids.is_empty() {
            spec["region_ids"] = json!(g.region_ids);
        }
        groups.insert(name, json!({"spec":spec,"update_mask":null}));
    }
    Ok(json!({"identity":req.identity,"upsert_scaling_groups":groups,"remove_scaling_groups":null}))
}

fn summary(payloads: &Payloads) -> Result<Option<Payloads>, Error> {
    #[derive(serde::Deserialize, Default)]
    struct Reply {
        spec: Option<Spec>,
    }
    #[derive(serde::Deserialize)]
    struct Spec {
        scaling_group_specs: BTreeMap<String, Group>,
    }
    #[derive(serde::Deserialize)]
    struct Group {
        task_types: Vec<i32>,
        #[serde(default)]
        region_ids: Vec<String>,
        compute: Provider,
    }
    #[derive(serde::Deserialize)]
    struct Provider {
        provider_type: String,
    }
    let response: Reply = value::from_json(value::first(Some(payloads))).map_err(invalid)?;
    let Some(spec) = response.spec.filter(|s| !s.scaling_group_specs.is_empty()) else {
        return Ok(None);
    };
    let scaling_groups = spec
        .scaling_group_specs
        .into_iter()
        .map(|(k, g)| {
            (
                k,
                ComputeConfigScalingGroupSummary {
                    task_queue_types: g.task_types,
                    region_ids: g.region_ids,
                    provider_type: g.compute.provider_type,
                },
            )
        })
        .collect();
    Ok(Some(encode(&ComputeConfigSummary { scaling_groups })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::compute::v1::{
        ComputeConfigScalingGroup, ComputeConfigScalingGroupUpdate, ComputeProvider, ComputeScaler,
    };

    fn input(provider: &str, endpoint: &str, scaler: &str) -> UpdateWorkerControllerInstanceInput {
        let group = ComputeConfigScalingGroup {
            task_queue_types: vec![1],
            provider: Some(ComputeProvider {
                r#type: provider.into(),
                nexus_endpoint: endpoint.into(),
                ..Default::default()
            }),
            scaler: Some(ComputeScaler {
                r#type: scaler.into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        UpdateWorkerControllerInstanceInput {
            upsert_scaling_groups: [(
                "primary".into(),
                ComputeConfigScalingGroupUpdate {
                    scaling_group: Some(group),
                    update_mask: None,
                },
            )]
            .into(),
            ..Default::default()
        }
    }

    #[test]
    fn local_provider_only() {
        let request = input("test-invoke", "", "no-sync");
        assert!(update_args(&request).is_ok());
        for other in [
            input("other", "", "no-sync"),
            input("test-invoke", "endpoint", "no-sync"),
            input("test-invoke", "", "other"),
        ] {
            assert!(update_args(&other).is_err());
        }
    }

    #[test]
    fn scaling_preserves_masks_and_limits_providers() {
        let mut req = input("test-invoke", "", "no-sync");
        let mut mask = prost_types::FieldMask {
            paths: vec!["provider.details".into()],
        };
        req.upsert_scaling_groups
            .get_mut("primary")
            .unwrap()
            .update_mask = Some(mask.clone());
        assert_eq!(
            scaling_args(&req).unwrap()["upsert_scaling_groups"]["primary"]["update_mask"],
            json!(["provider.details"])
        );
        mask.paths.push("provider.type".into());
        req.upsert_scaling_groups
            .get_mut("primary")
            .unwrap()
            .update_mask = Some(mask);
        assert!(scaling_args(&req).is_err());
        assert!(scaling_args(&input("other", "", "no-sync")).is_err());
        req.upsert_scaling_groups.clear();
        req.remove_scaling_groups.push("secondary".into());
        assert_eq!(
            scaling_args(&req).unwrap()["remove_scaling_groups"],
            json!(["secondary"])
        );
    }

    #[test]
    fn rejects_mutating_existing_groups() {
        let mut request = input("test-invoke", "", "no-sync");
        request.remove_scaling_groups.push("secondary".into());
        assert!(update_args(&request).is_err());
        request.remove_scaling_groups.clear();
        request
            .upsert_scaling_groups
            .get_mut("primary")
            .unwrap()
            .update_mask = Some(Default::default());
        assert!(update_args(&request).is_err());
    }
}
