//! Dedicated parent-close processor. Never register on the shared per-namespace queue.
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    go::Duration,
    headers::{CallerInfo, caller_type, current_caller, scope},
    metrics::{
        Handler,
        defs::names::PARENT_CLOSE_POLICY_PROCESSOR_SCOPE,
        defs::{PARENT_CLOSE_POLICY_PROCESSOR_FAILURES, PARENT_CLOSE_POLICY_PROCESSOR_SUCCESS},
        tags,
    },
    timestamp::to_proto_duration,
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_proto::temporal::api::{
    common::v1::WorkflowType, enums::v1::WorkflowIdReusePolicy, taskqueue::v1::TaskQueue,
    workflowservice::v1::workflow_service_server::WorkflowService,
};
use temporal_proto::temporal::server::api::persistence::v1::ChildExecutionInfo;
use temporal_proto::temporal::{
    api::{
        common::v1::{RetryPolicy, WorkflowExecution},
        enums::v1::ParentClosePolicy,
        workflowservice::v1 as public,
    },
    server::api::historyservice::v1::{self as history, history_service_server::HistoryService},
};
use temporal_workflow::{ActivityOptions, Error, Registry, value};
use tonic::Request;
use uuid::Uuid;

#[cfg(feature = "eval-parent-routing")]
mod routing;
#[cfg(feature = "eval-parent-routing")]
pub use routing::valid_eval_route;

type Resolve = dyn Fn(&str) -> Result<Arc<dyn WorkflowService>, ServiceError> + Send + Sync;

#[derive(Clone)]
pub struct Forwarding {
    current_cluster: String,
    config: Arc<Collection>,
    resolve: Arc<Resolve>,
}

impl Forwarding {
    pub fn new(
        current_cluster: String,
        config: Arc<Collection>,
        resolve: impl Fn(&str) -> Result<Arc<dyn WorkflowService>, ServiceError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            current_cluster,
            config,
            resolve: Arc::new(resolve),
        }
    }
}

impl From<WorkflowExecution> for Parent {
    fn from(p: WorkflowExecution) -> Self {
        Self {
            workflow_id: p.workflow_id,
            run_id: p.run_id,
        }
    }
}

/// History has released the parent lease before issuing this RPC.
pub async fn dispatch(
    frontend: &dyn WorkflowService,
    config: &Arc<Collection>,
    parent: WorkflowExecution,
    children: Vec<ChildExecutionInfo>,
) -> Result<(), ServiceError> {
    let executions = children
        .into_iter()
        .map(|c| Detail {
            namespace: c.namespace,
            namespace_id: c.namespace_id,
            workflow_id: c.started_workflow_id,
            run_id: c.started_run_id,
            policy: c.parent_close_policy,
        })
        .collect();
    send(frontend, config, Some(parent), executions, None).await
}

async fn send(
    frontend: &dyn WorkflowService,
    config: &Arc<Collection>,
    parent: Option<WorkflowExecution>,
    executions: Vec<Detail>,
    remote_from: Option<&str>,
) -> Result<(), ServiceError> {
    let count = keys::NUM_PARENT_CLOSE_POLICY_SYSTEM_WORKFLOWS
        .get(config)
        .get();
    if count <= 0 {
        return Err(ServiceError::invalid_argument(
            "parent close policy workflow count must be positive",
        ));
    }
    let slot = Uuid::new_v4().as_u128() % count as u128;
    let batch = Batch {
        parent_execution: parent.map(Parent::from),
        executions: Some(executions),
    };
    let namespace = temporal_common::primitives::SYSTEM_LOCAL_NAMESPACE.to_owned();
    let request_id = Uuid::new_v4().to_string();
    #[cfg(feature = "eval-parent-routing")]
    let (namespace, request_id) = if remote_from.is_none() {
        match routing::authorize(&batch, count).await? {
            routing::Decision::Send(name, id) => {
                if !keys::ENABLE_SIGNAL_WITH_START_REQUEST_ID_DEDUPLICATION
                    .get(config)
                    .value(&name)
                {
                    return Err(ServiceError::unavailable(
                        "parent signal deduplication disabled",
                    ));
                }
                (name, id)
            }
            routing::Decision::Committed => return Ok(()),
        }
    } else {
        (namespace, request_id)
    };
    let request = public::SignalWithStartWorkflowExecutionRequest {
        namespace,
        workflow_id: format!("parent-close-policy-workflow-{slot}"),
        workflow_type: Some(WorkflowType {
            name: WORKFLOW.into(),
        }),
        task_queue: Some(TaskQueue {
            name: TASK_QUEUE.into(),
            ..Default::default()
        }),
        // The local Go SDK call has a single nil argument. Remote delivery has no arguments.
        input: remote_from
            .is_none()
            .then(|| value::single(temporal_common::payload::nil())),
        workflow_task_timeout: Some(to_proto_duration(Duration::from_secs(60))),
        workflow_id_reuse_policy: if cfg!(feature = "eval-parent-routing") && remote_from.is_none()
        {
            WorkflowIdReusePolicy::RejectDuplicate as i32
        } else {
            WorkflowIdReusePolicy::AllowDuplicate as i32
        },
        identity: remote_from.map_or_else(
            || "history-service".to_owned(),
            |cluster| format!("{cluster}-worker-service"),
        ),
        request_id,
        signal_name: SIGNAL.into(),
        signal_input: Some(value::single(value::json(&batch))),
        ..Default::default()
    };
    let timeout = std::time::Duration::from_millis(400);
    let mut request = Request::new(request);
    request.set_timeout(timeout);
    tokio::time::timeout(
        timeout,
        frontend.signal_with_start_workflow_execution(request),
    )
    .await
    .map_err(|_| ServiceError::deadline_exceeded("parent close policy signal deadline"))??;
    #[cfg(feature = "eval-parent-routing")]
    if remote_from.is_none() && std::env::var("PARENT_DROP_ACK").as_deref() == Ok("1") {
        eprintln!("synthetic lost parent signal acknowledgement");
        return Err(ServiceError::unavailable(
            "synthetic lost parent signal acknowledgement",
        ));
    }
    Ok(())
}

pub fn register_activity_with_forwarding(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    metrics: Handler,
    forwarding: Forwarding,
) {
    register(registry, history, metrics, Some(forwarding), None);
}

pub const TASK_QUEUE: &str = "temporal-sys-processor-parent-close-policy";
pub const WORKFLOW: &str = "temporal-sys-parent-close-policy-workflow";
pub const ACTIVITY: &str = "temporal-sys-parent-close-policy-activity";
pub const SIGNAL: &str = "ParentClosePolicyProcessorChannelName";

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Parent {
    workflow_id: String,
    run_id: String,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Detail {
    namespace: String,
    #[serde(rename = "NamespaceID")]
    namespace_id: String,
    #[serde(rename = "WorkflowID")]
    workflow_id: String,
    #[serde(rename = "RunID")]
    run_id: String,
    policy: i32,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Batch {
    parent_execution: Option<Parent>,
    executions: Option<Vec<Detail>>,
}

pub fn register_workflow(registry: &mut Registry) {
    registry.workflow(WORKFLOW, |ctx, _| async move {
        let requests = ctx.signal_channel(SIGNAL, |input| {
            value::from_json::<Batch>(value::first(input))
        });
        while let Some(batch) = requests.try_receive() {
            let options = ActivityOptions {
                schedule_to_start: Duration::from_secs(60),
                start_to_close: Duration::from_secs(300),
                retry_policy: Some(RetryPolicy {
                    initial_interval: Some(to_proto_duration(Duration::from_secs(10))),
                    backoff_coefficient: 1.7,
                    maximum_interval: Some(to_proto_duration(Duration::from_secs(300))),
                    ..Default::default()
                }),
                ..Default::default()
            };
            // Go drains the next signal even when the activity exhausted its retries.
            let _ = ctx
                .execute_activity(options, ACTIVITY, [value::json(&batch)])
                .get()
                .await;
        }
        Ok(None)
    });
}

pub fn register_activity(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    metrics: Handler,
) {
    register(registry, history, metrics, None, None);
}

/// The isolated processor may only act on children of its pinned local namespace.
/// Never forward this profile to another cluster.
pub fn isolated_registry(
    history: Arc<dyn HistoryService>,
    metrics: Handler,
    namespace: String,
    id: String,
) -> Registry {
    let mut registry = Registry::new();
    register_workflow(&mut registry);
    register(&mut registry, history, metrics, None, Some((namespace, id)));
    registry
}

fn register(
    registry: &mut Registry,
    history: Arc<dyn HistoryService>,
    metrics: Handler,
    forwarding: Option<Forwarding>,
    scope: Option<(String, String)>,
) {
    registry.run_activities_as(CallerInfo::system(caller_type::BACKGROUND_HIGH));
    let metrics = metrics.with_tags(&[tags::operation(PARENT_CLOSE_POLICY_PROCESSOR_SCOPE)]);
    registry.activity(ACTIVITY, move |ctx, input| {
        let history = history.clone();
        let metrics = metrics.clone();
        let forwarding = forwarding.clone();
        let pin = scope.clone();
        async move {
            let batch: Batch = value::from_json(value::first(input.as_ref()))
                .map_err(|e| Error::application(e.to_string(), "", false))?;
            // Reject the entire batch before a valid prefix can reach History.
            if let Some((name, id)) = pin
                && (ctx.info.namespace != name
                    || ctx.info.task_queue != TASK_QUEUE
                    || ctx.info.workflow_type != WORKFLOW
                    || batch
                        .executions
                        .iter()
                        .flatten()
                        .any(|child| child.namespace != name || child.namespace_id != id))
            {
                return Err(Error::application(
                    "unexpected parent-close target",
                    "InvalidArgument",
                    true,
                ));
            }
            let mut remote = std::collections::BTreeMap::<String, Vec<Detail>>::new();
            let parent = batch.parent_execution.map(|p| WorkflowExecution {
                workflow_id: p.workflow_id,
                run_id: p.run_id,
            });
            for detail in batch.executions.unwrap_or_default() {
                let Ok(policy @ (ParentClosePolicy::Terminate | ParentClosePolicy::RequestCancel)) =
                    ParentClosePolicy::try_from(detail.policy)
                else {
                    continue;
                };
                let mut caller = current_caller();
                caller.name.clone_from(&detail.namespace);
                match scope::with_caller(
                    caller,
                    apply(history.as_ref(), parent.clone(), &detail, policy),
                )
                .await
                {
                    Ok(()) => PARENT_CLOSE_POLICY_PROCESSOR_SUCCESS
                        .with(&metrics)
                        .record(1),
                    Err(e) => match e.kind() {
                        ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_) => {}
                        ErrorKind::NamespaceNotActive(info) if forwarding.is_some() => {
                            remote
                                .entry(info.active_cluster.clone())
                                .or_default()
                                .push(detail);
                        }
                        _ => {
                            PARENT_CLOSE_POLICY_PROCESSOR_FAILURES
                                .with(&metrics)
                                .record(1);
                            return Err(crate::service_error(&e));
                        }
                    },
                }
            }
            if let Some(forwarding) = forwarding {
                for (cluster, executions) in remote {
                    let frontend =
                        (forwarding.resolve)(&cluster).map_err(|e| crate::service_error(&e))?;
                    send(
                        frontend.as_ref(),
                        &forwarding.config,
                        parent.clone(),
                        executions,
                        Some(&forwarding.current_cluster),
                    )
                    .await
                    .map_err(|e| crate::service_error(&e))?;
                }
            }
            Ok(None)
        }
    });
}

async fn apply(
    history: &dyn HistoryService,
    parent: Option<WorkflowExecution>,
    detail: &Detail,
    policy: ParentClosePolicy,
) -> Result<(), ServiceError> {
    // Legacy batches have no parent. History rejects child-only requests without both IDs.
    let child_workflow_only = parent
        .as_ref()
        .is_some_and(|p| !p.workflow_id.is_empty() && !p.run_id.is_empty());
    let execution = Some(WorkflowExecution {
        workflow_id: detail.workflow_id.clone(),
        run_id: String::new(),
    });
    if policy == ParentClosePolicy::Terminate {
        history
            .terminate_workflow_execution(Request::new(
                history::TerminateWorkflowExecutionRequest {
                    namespace_id: detail.namespace_id.clone(),
                    external_workflow_execution: parent,
                    child_workflow_only,
                    terminate_request: Some(public::TerminateWorkflowExecutionRequest {
                        namespace: detail.namespace.clone(),
                        workflow_execution: execution,
                        first_execution_run_id: detail.run_id.clone(),
                        reason: "by parent close policy".into(),
                        identity: WORKFLOW.into(),
                        ..Default::default()
                    }),
                },
            ))
            .await?;
    } else {
        history
            .request_cancel_workflow_execution(Request::new(
                history::RequestCancelWorkflowExecutionRequest {
                    namespace_id: detail.namespace_id.clone(),
                    external_workflow_execution: parent,
                    child_workflow_only,
                    cancel_request: Some(public::RequestCancelWorkflowExecutionRequest {
                        namespace: detail.namespace.clone(),
                        workflow_execution: execution,
                        first_execution_run_id: detail.run_id.clone(),
                        identity: WORKFLOW.into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ))
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod isolated_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use temporal_workflow::{ActivityContext, ActivityInfo};
    use tonic::{Response, Status};

    #[derive(Default)]
    struct History(AtomicUsize);

    #[tonic::async_trait]
    impl HistoryService for History {
        async fn terminate_workflow_execution(
            &self,
            request: Request<history::TerminateWorkflowExecutionRequest>,
        ) -> Result<Response<history::TerminateWorkflowExecutionResponse>, Status> {
            assert_eq!(request.get_ref().namespace_id, "pinned");
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(Default::default()))
        }
    }

    #[tokio::test]
    async fn parent_scope_rejects_mixed_batch_before_history() {
        let history = Arc::new(History::default());
        let registry = isolated_registry(
            history.clone(),
            Handler::noop(),
            "evals-parent-test".into(),
            "pinned".into(),
        );
        let now = chrono::Utc::now();
        let ctx = ActivityContext {
            info: ActivityInfo {
                activity_type: ACTIVITY.into(),
                activity_id: "test".into(),
                attempt: 1,
                namespace: "evals-parent-test".into(),
                task_queue: TASK_QUEUE.into(),
                workflow_type: WORKFLOW.into(),
                workflow_execution: Default::default(),
                scheduled_time: now,
                started_time: now,
                deadline: now + chrono::TimeDelta::seconds(10),
                heartbeat_timeout: Duration::ZERO,
                is_local: false,
                heartbeat_details: None,
            },
            cancel: tokio_util::sync::CancellationToken::new(),
            heartbeat: None,
        };
        let child = |name: &str, id: &str| Detail {
            namespace: name.into(),
            namespace_id: id.into(),
            workflow_id: "child".into(),
            policy: ParentClosePolicy::Terminate as i32,
            ..Default::default()
        };
        let input = |name: &str, id: &str| {
            Some(value::single(value::json(&Batch {
                executions: Some(vec![child("evals-parent-test", "pinned"), child(name, id)]),
                ..Default::default()
            })))
        };
        for (name, id) in [("evals-parent-test", "other"), ("other", "pinned")] {
            assert_eq!(
                registry
                    .dispatch_for_test(ctx.clone(), input(name, id))
                    .await
                    .unwrap(),
                Err(Error::application(
                    "unexpected parent-close target",
                    "InvalidArgument",
                    true
                ))
            );
        }
        assert_eq!(history.0.load(Ordering::SeqCst), 0);
        registry
            .dispatch_for_test(ctx, input("evals-parent-test", "pinned"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(history.0.load(Ordering::SeqCst), 2);
    }
}
