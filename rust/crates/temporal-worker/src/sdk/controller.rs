//! Update-with-start for the isolated controller comparison. No production
//! provider, endpoint or opaque provider configuration is accepted here.
use super::sdk_message;
use crate::deployment::start_workflow;
use serde::Deserialize;
use serde_json::json;
use std::collections::BTreeMap;
use temporal_proto::temporal::{
    api::{
        common::v1::{Payloads, WorkflowExecution},
        compute::v1::{ComputeConfigScalingGroupSummary, ComputeConfigSummary},
        enums::v1::UpdateWorkflowExecutionLifecycleStage as Stage,
        update::v1::{Input, Meta, Request, WaitPolicy, outcome::Value},
        workflowservice::v1::{
            ExecuteMultiOperationRequest, ExecuteMultiOperationResponse,
            UpdateWorkflowExecutionRequest,
            execute_multi_operation_request::{Operation, operation::Operation as Op},
            execute_multi_operation_response::response::Response,
        },
    },
    server::api::deployment::v1::UpdateWorkerControllerInstanceInput,
};
use temporal_searchattribute::{encode_keyword, sadefs::TEMPORAL_NAMESPACE_DIVISION};
use temporal_workflow::{ActivityContext, Error, Registry, value};
use temporalio_client::Client;

const PROVIDER: &str = "test-invoke";

#[derive(Default, Deserialize)]
struct Reply {
    spec: Option<Spec>,
}
#[derive(Deserialize)]
struct Spec {
    scaling_group_specs: BTreeMap<String, Group>,
}
#[derive(Deserialize)]
struct Group {
    task_types: Option<Vec<i32>>,
    region_ids: Option<Vec<String>>,
    compute: Provider,
}
#[derive(Deserialize)]
struct Provider {
    provider_type: String,
}

fn invalid(reason: impl ToString) -> Error {
    Error::application(reason.to_string(), "errInvalidComputeConfig", true)
}

fn project(payloads: &Payloads) -> Result<Option<Payloads>, Error> {
    let reply: Reply = value::from_json(value::first(Some(payloads))).map_err(invalid)?;
    let Some(spec) = reply.spec else {
        return Ok(None);
    };
    let mut summary = ComputeConfigSummary::default();
    for (name, g) in spec.scaling_group_specs {
        if g.compute.provider_type != PROVIDER {
            return Err(invalid("unexpected provider"));
        }
        summary.scaling_groups.insert(
            name,
            ComputeConfigScalingGroupSummary {
                provider_type: g.compute.provider_type,
                task_queue_types: g.task_types.unwrap_or_default(),
                region_ids: g.region_ids.unwrap_or_default(),
            },
        );
    }
    Ok((!summary.scaling_groups.is_empty()).then(|| value::single(value::message(&summary))))
}

fn arguments(input: &UpdateWorkerControllerInstanceInput) -> Result<Payloads, Error> {
    let mut groups = BTreeMap::new();
    for (name, update) in &input.upsert_scaling_groups {
        let group = update
            .scaling_group
            .as_ref()
            .ok_or_else(|| invalid("missing scaling group"))?;
        let provider = group
            .provider
            .as_ref()
            .ok_or_else(|| invalid("missing provider"))?;
        if provider.r#type != PROVIDER
            || !provider.nexus_endpoint.is_empty()
            || provider.details.is_some()
            || group.scaler.is_some()
        {
            return Err(invalid(
                "only isolated test-invoke groups without external configuration are enabled",
            ));
        }
        groups.insert(name,json!({"spec":{"task_types":group.task_queue_types,"region_ids":group.region_ids,"compute":{"provider_type":PROVIDER}},"update_mask":update.update_mask.as_ref().map(|mask|&mask.paths)}));
    }
    Ok(value::single(value::json(
        &json!({"identity":input.identity,"upsert_scaling_groups":groups,"remove_scaling_groups":input.remove_scaling_groups}),
    )))
}

async fn update(
    ctx: ActivityContext,
    raw: Option<Payloads>,
    client: Client,
    namespace_id: String,
) -> Result<Option<Payloads>, Error> {
    let input: UpdateWorkerControllerInstanceInput =
        value::to_message(value::first(raw.as_ref())).map_err(invalid)?;
    let v = input
        .version
        .as_ref()
        .ok_or_else(|| invalid("missing controller version"))?;
    let namespace = ctx.info.namespace.clone();
    let workflow_id = format!(
        "temporal-sys-worker-controller-instance:{}:{}",
        v.deployment_name, v.build_id
    );
    let id = uuid::Uuid::new_v4().to_string();
    let args = json!({"namespace_name":namespace,"namespace_id":namespace_id,"deployment_name":v.deployment_name,"build_id":v.build_id,"state":null});
    let mut start = start_workflow(
        &namespace,
        workflow_id.clone(),
        "temporal-sys-worker-controller-instance-workflow",
        &input.identity,
        &id,
        value::single(value::json(&args)),
    );
    start.task_queue.get_or_insert_default().name = "eval-controller".into();
    start
        .search_attributes
        .get_or_insert_default()
        .indexed_fields
        .insert(
            TEMPORAL_NAMESPACE_DIVISION.into(),
            encode_keyword("TemporalWorkerControllerInstance"),
        );
    let update = UpdateWorkflowExecutionRequest {
        namespace: namespace.clone(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: workflow_id.clone(),
            ..Default::default()
        }),
        request: Some(Request {
            meta: Some(Meta {
                update_id: id,
                identity: input.identity.clone(),
            }),
            input: Some(Input {
                name: "update-worker-controller-instance".into(),
                args: Some(arguments(&input)?),
                ..Default::default()
            }),
            ..Default::default()
        }),
        wait_policy: Some(WaitPolicy {
            lifecycle_stage: Stage::Completed as i32,
        }),
        ..Default::default()
    };
    let request = ExecuteMultiOperationRequest {
        namespace,
        resource_id: workflow_id,
        operations: [Op::StartWorkflow(start), Op::UpdateWorkflow(update)]
            .map(|op| Operation {
                operation: Some(op),
            })
            .into(),
    };
    let mut service = client.connection().workflow_service();
    loop {
        let req = tonic::Request::new(sdk_message(&request).map_err(invalid)?);
        let response = tokio::select! {()=ctx.cancel.cancelled()=>return Err(Error::canceled(None)),r=service.execute_multi_operation(req)=>r.map_err(|e|crate::service_error(&e.into()))?};
        let result: ExecuteMultiOperationResponse =
            sdk_message(&response.into_inner()).map_err(invalid)?;
        let Some(Response::UpdateWorkflow(reply)) =
            result.responses.into_iter().nth(1).and_then(|r| r.response)
        else {
            return Err(invalid("missing controller update response"));
        };
        if reply.stage() != Stage::Completed {
            continue;
        }
        return match reply.outcome.and_then(|o| o.value) {
            Some(Value::Success(p)) => project(&p),
            Some(Value::Failure(f)) => Err(invalid(f.message)),
            None => Err(invalid("missing controller outcome")),
        };
    }
}

pub fn register_test_controller(registry: &mut Registry, client: Client, namespace_id: String) {
    for name in [
        "UpdateWorkerControllerInstanceFromDeployment",
        "UpdateWorkerControllerInstance",
    ] {
        let client = client.clone();
        let namespace_id = namespace_id.clone();
        registry.activity(name, move |ctx, input| {
            update(ctx, input, client.clone(), namespace_id.clone())
        });
    }
}
