//! Parent activities issue version updates through History. A short wait may
//! expire before completion, so retain both request IDs across RPC retries.
use super::*;
use crate::deployment::*;
use temporal_proto::temporal::{
    api::{
        enums::v1::WorkerDeploymentVersionStatus, failure::v1::failure::FailureInfo,
        update::v1::outcome::Value,
    },
    server::api::{
        deployment::v1::{
            DeleteVersionActivityArgs, DeleteVersionArgs, DeleteWorkerControllerInstanceInput,
            RegisterWorkerInVersionArgs, SyncVersionStateActivityArgs,
            SyncVersionStateActivityResult, SyncVersionStateResponse, VersionLocalState,
            WorkerDeploymentVersionWorkflowArgs,
        },
        historyservice::v1::{
            execute_multi_operation_response::response::Response,
            history_service_server::HistoryService,
        },
    },
};
use temporal_worker_versioning::WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX;
use temporal_worker_versioning::version as versions;

pub(super) const DELETE: &str = "DeleteWorkerDeploymentVersion";
const WCI: &str = "DeleteWorkerControllerInstance";
pub(super) const REGISTER: &str = "RegisterWorkerInVersion";
pub(super) const SYNC: &str = "SyncWorkerDeploymentVersion";

fn invalid(e: impl ToString) -> Error {
    Error::application(e.to_string(), "InvalidArgument", true)
}

pub(super) fn register(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    namespace_id: String,
    max: i64,
) {
    register_actions(
        registry,
        history,
        namespace_id,
        max,
        &[REGISTER, SYNC, DELETE, WCI],
    );
}

pub(crate) fn register_routing(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    namespace_id: String,
    max: i64,
    deletion_scope: Option<String>,
) {
    if let Some(scope) = deletion_scope {
        // Go binds the same controller client to parent rollback and version
        // deletion. Keep its lifetime tied to this namespace worker registry.
        let client = history.clone();
        let id = namespace_id.clone();
        registry.activity(provision::DELETE, move |ctx, args| {
            let allowed = ctx.info.namespace == scope
                && ctx.info.task_queue == temporal_common::primitives::PER_NS_WORKER_TASK_QUEUE
                && ctx.info.workflow_type == WORKFLOW_TYPE;
            let client = client.clone();
            let id = id.clone();
            async move {
                if !allowed {
                    return Err(invalid("unexpected controller cleanup scope"));
                }
                execute(ctx, args, provision::DELETE, client, id, max).await
            }
        });
        creation::register_start(registry, history, namespace_id, max);
    } else {
        register_actions(registry, history, namespace_id, max, &[REGISTER, SYNC]);
    }
}

fn register_actions(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    namespace_id: String,
    max: i64,
    actions: &[&'static str],
) {
    for &action in actions {
        let history = history.clone();
        let namespace_id = namespace_id.clone();
        registry.activity(action, move |ctx, args| {
            execute(
                ctx,
                args,
                action,
                history.clone(),
                namespace_id.clone(),
                max,
            )
        });
    }
}
#[allow(deprecated)]
async fn execute(
    ctx: temporal_workflow::ActivityContext,
    args: Option<Payloads>,
    action: &str,
    history: Arc<dyn HistoryService>,
    namespace_id: String,
    max: i64,
) -> Result<Option<Payloads>, Error> {
    let namespace = ctx.info.namespace.clone();
    let mut identity = format!(
        "worker-deployment workflow {}",
        ctx.info.workflow_execution.workflow_id
    );
    let (key, id, method, arguments) = if action == REGISTER {
        let a: RegisterWorkerInVersionArgs = decode(args.as_ref()).map_err(invalid)?;
        (
            a.version.clone(),
            uuid::Uuid::new_v4().to_string(),
            "register-task-queue-worker",
            encode(&a),
        )
    } else if action == DELETE {
        let a: DeleteVersionActivityArgs = decode(args.as_ref()).map_err(invalid)?;
        (
            a.version.clone(),
            a.request_id,
            "delete-version",
            encode(&DeleteVersionArgs {
                identity: identity.clone(),
                version: a.version,
                skip_drainage: a.skip_drainage,
                async_propagation: a.async_propagation,
                ..Default::default()
            }),
        )
    } else if matches!(action, WCI | provision::DELETE) {
        let a: DeleteWorkerControllerInstanceInput = decode(args.as_ref()).map_err(invalid)?;
        identity = a.identity;
        let mut input = std::collections::BTreeMap::new();
        if !identity.is_empty() {
            input.insert("identity", &identity);
        }
        (
            versions::external_to_string_v31(a.version.as_ref()),
            uuid::Uuid::new_v4().to_string(),
            "delete-worker-controller-instance",
            value::single(value::json(&input)),
        )
    } else {
        let a: SyncVersionStateActivityArgs = decode(args.as_ref()).map_err(invalid)?;
        (
            a.version,
            a.request_id,
            "sync-version-state",
            encode(&a.update_args.ok_or_else(|| invalid("missing update"))?),
        )
    };
    let v = versions::from_string_v31(&key)
        .map_err(invalid)?
        .ok_or_else(|| invalid("missing version"))?;
    versions::validate_field(versions::DEPLOYMENT_NAME_FIELD, &v.deployment_name, max)
        .map_err(invalid)?;
    versions::validate_field(versions::BUILD_ID_FIELD, &v.build_id, max).map_err(invalid)?;
    if action == provision::DELETE {
        let expected = format!(
            "{}:{}",
            temporal_worker_versioning::WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX,
            v.deployment_name
        );
        if ctx.info.workflow_execution.workflow_id != expected {
            return Err(invalid("unexpected controller cleanup parent"));
        }
    }
    let workflow_id = if matches!(action, WCI | provision::DELETE) {
        format!(
            "temporal-sys-worker-controller-instance:{}:{}",
            v.deployment_name, v.build_id
        )
    } else {
        format!(
            "{}{}{}",
            WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX,
            versions::DELIMITER,
            versions::to_string_v32(Some(&v))
        )
    };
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
                args: Some(arguments),
                ..Default::default()
            }),
            ..Default::default()
        }),
        wait_policy: Some(WaitPolicy {
            lifecycle_stage: UpdateWorkflowExecutionLifecycleStage::Completed as i32,
        }),
        ..Default::default()
    };
    let start = (action == REGISTER).then(|| {
        let args = WorkerDeploymentVersionWorkflowArgs {
            namespace_name: namespace.clone(),
            namespace_id: namespace_id.clone(),
            version_state: Some(VersionLocalState {
                version: Some(v),
                create_time: Some(std::time::SystemTime::now().into()),
                status: WorkerDeploymentVersionStatus::Inactive as i32,
                drainage_info: Some(Default::default()),
                sync_batch_size: 25,
                ..Default::default()
            }),
        };
        update_with_start(
            &namespace_id,
            start_workflow(
                &namespace,
                workflow_id,
                VERSION_WORKFLOW_TYPE,
                &identity,
                &id,
                encode(&args),
            ),
            update.clone(),
        )
    });
    let request = history::UpdateWorkflowExecutionRequest {
        namespace_id,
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
                            .find_map(|op| match op.response {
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
            Err(e)
                if matches!(action, DELETE | WCI | provision::DELETE)
                    && e.code() == tonic::Code::NotFound =>
            {
                return Ok(None);
            }
            Err(e) => return Err(crate::service_error(&e.into())),
            Ok(response) => response.ok_or_else(|| invalid("missing update response"))?,
        };
        if response.stage() != UpdateWorkflowExecutionLifecycleStage::Completed {
            continue;
        }
        let payloads = match response.outcome.and_then(|o| o.value) {
            Some(Value::Success(p)) => Some(p),
            Some(Value::Failure(f)) => match f.failure_info {
                Some(FailureInfo::ApplicationFailureInfo(info)) if info.r#type == "errNoChange" => {
                    info.details
                }
                Some(FailureInfo::ApplicationFailureInfo(info)) => {
                    return Err(Error::application(
                        f.message,
                        info.r#type,
                        info.non_retryable,
                    ));
                }
                _ => return Err(Error::application(f.message, "Internal", false)),
            },
            None => return Err(invalid("missing outcome")),
        };
        if action != SYNC {
            return Ok(None);
        }
        let res: SyncVersionStateResponse = decode(payloads.as_ref()).map_err(invalid)?;
        return Ok(Some(encode(&SyncVersionStateActivityResult {
            summary: res.summary,
            version_state: res.version_state,
        })));
    }
}
