//! Cancel requests and signals to other workflows. Never hold the lease of the source across an RPC
//! to the target.
use std::collections::HashSet;

use super::updates::loader;
use super::*;
use crate::history_builder::EventAttributes;
use crate::tasks::{Task, TaskKind};
use crate::workflow::mutable_state::ExternalWorkflow;
use temporal_common::error::ErrorKind;
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::{Namespace, Registry};
use temporal_proto::temporal::api::command::v1::{
    RequestCancelExternalWorkflowExecutionCommandAttributes,
    SignalExternalWorkflowExecutionCommandAttributes,
};
use temporal_proto::temporal::api::enums::v1::{
    CancelExternalWorkflowExecutionFailedCause as CancelCause,
    SignalExternalWorkflowExecutionFailedCause as SignalCause,
};
use temporal_proto::temporal::api::history::v1::{
    RequestCancelExternalWorkflowExecutionInitiatedEventAttributes as CancelInitiated,
    SignalExternalWorkflowExecutionInitiatedEventAttributes as SignalInitiated,
};
use temporal_proto::temporal::api::workflowservice::v1 as public;

const IDENTITY: &str = "history-service";

/// The settings that commands are checked against.
pub(super) struct Limits {
    cross_namespace: bool,
    max_id_length: usize,
}

impl Limits {
    pub(super) fn new(config: &Arc<Collection>) -> Self {
        let max_id_length = keys::MAX_ID_LENGTH_LIMIT.get(config).get();
        Self {
            cross_namespace: keys::ENABLE_CROSS_NAMESPACE_COMMANDS.get(config).get(),
            max_id_length: usize::try_from(max_id_length).unwrap_or(0),
        }
    }

    /// The ID of the target namespace, which is the own one if the command names none.
    pub(super) async fn target(
        &self,
        state: &MutableState,
        namespaces: &Registry,
        name: &str,
    ) -> Result<String> {
        let source = state.namespace();
        if name.is_empty() {
            return Ok(source.id().to_owned());
        }
        let target = namespaces.by_name(name).await?;
        self.check_namespaces(source, &target)?;
        Ok(target.id().to_owned())
    }

    fn check_namespaces(&self, source: &Namespace, target: &Namespace) -> Result<()> {
        if source.id() == target.id() {
            return Ok(());
        }
        if !self.cross_namespace {
            return Err(Error::invalid_argument(
                "cross namespace commands are not allowed",
            ));
        }
        if !source.is_global() && !target.is_global() {
            return Ok(());
        }
        // A global namespace on a single cluster is as good as a local one.
        if let ([a], [b]) = (source.cluster_names(), target.cluster_names())
            && a == b
        {
            return Ok(());
        }
        Err(Error::invalid_argument(format!(
            "unable to process cross namespace command between {} and {}",
            source.name(),
            target.name()
        )))
    }
}

fn is_invalid_run_id(run_id: &str) -> bool {
    !run_id.is_empty() && uuid::Uuid::parse_str(run_id).is_err()
}

/// Returns the ID of the target namespace. `children` are the workflow IDs that this workflow task
/// starts.
pub(super) async fn validate_cancel(
    state: &MutableState,
    namespaces: &Registry,
    limits: &Limits,
    children: &HashSet<String>,
    command: &RequestCancelExternalWorkflowExecutionCommandAttributes,
) -> Result<String> {
    const NAME: &str = "RequestCancelExternalWorkflowExecutionCommand";
    let target = limits.target(state, namespaces, &command.namespace).await?;
    let (id, run, namespace) = (&command.workflow_id, &command.run_id, &command.namespace);
    let limit = limits.max_id_length;
    let problem = if id.is_empty() {
        format!("WorkflowId is not set on {NAME}. Namespace={namespace} RunId={run}")
    } else if namespace.len() > limit {
        format!(
            "Namespace on {NAME} exceeds length limit. WorkflowId={id} RunId={run} \
             Namespace={namespace} Length={} Limit={limit}",
            namespace.len()
        )
    } else if id.len() > limit {
        format!(
            "WorkflowId on {NAME} exceeds length limit. WorkflowId={id} Length={} Limit={limit} \
             RunId={run} Namespace={namespace}",
            id.len()
        )
    } else if is_invalid_run_id(run) {
        format!("Invalid RunId set on {NAME}. WorkflowId={id} RunId={run} Namespace={namespace}")
    } else if children.contains(id.as_str()) {
        format!(
            "Start and RequestCancel for child workflow is not allowed in same workflow task. \
             WorkflowId={id} RunId={run} Namespace={namespace}"
        )
    } else {
        return Ok(target);
    };
    Err(Error::invalid_argument(problem))
}

/// Returns the ID of the target namespace.
pub(super) async fn validate_signal(
    state: &MutableState,
    namespaces: &Registry,
    limits: &Limits,
    command: &SignalExternalWorkflowExecutionCommandAttributes,
) -> Result<String> {
    const NAME: &str = "SignalExternalWorkflowExecutionCommand";
    let Some(execution) = &command.execution else {
        return Err(Error::invalid_argument(format!(
            "Execution is not set on {NAME}."
        )));
    };
    let target = limits.target(state, namespaces, &command.namespace).await?;
    let (id, run, namespace) = (
        &execution.workflow_id,
        &execution.run_id,
        &command.namespace,
    );
    let signal = &command.signal_name;
    let limit = limits.max_id_length;
    let problem = if id.is_empty() {
        format!(
            "WorkflowId is not set on {NAME}. Namespace={namespace} RunId={run} \
             SignalName={signal}"
        )
    } else if namespace.len() > limit {
        format!(
            "Namespace on {NAME} exceeds length limit. WorkflowId={id} Namespace={namespace} \
             Length={} Limit={limit} RunId={run} SignalName={signal}",
            namespace.len()
        )
    } else if id.len() > limit {
        format!(
            "WorkflowId on {NAME} exceeds length limit. WorkflowId={id} Length={} Limit={limit} \
             Namespace={namespace} RunId={run} SignalName={signal}",
            id.len()
        )
    } else if is_invalid_run_id(run) {
        format!(
            "Invalid RunId set on {NAME}. WorkflowId={id} Namespace={namespace} RunId={run} \
             SignalName={signal}"
        )
    } else if signal.is_empty() {
        format!(
            "SignalName is not set on {NAME}. WorkflowId={id} Namespace={namespace} RunId={run}"
        )
    } else {
        return Ok(target);
    };
    Err(Error::invalid_argument(problem))
}

/// The target namespace, `None` if it does not exist.
async fn find_namespace(
    namespaces: &Registry,
    id: &str,
    name: &str,
) -> Result<Option<Arc<Namespace>>> {
    let found = if id.is_empty() {
        namespaces.by_name(name).await
    } else {
        namespaces.by_id(id).await
    };
    match found {
        Ok(namespace) => Ok(Some(namespace)),
        Err(error) if matches!(error.kind(), ErrorKind::NamespaceNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn source_of(task: &Task) -> WorkflowExecution {
    WorkflowExecution {
        workflow_id: task.workflow_key.workflow_id.clone(),
        run_id: task.workflow_key.run_id.clone(),
    }
}

fn is_self(task: &Task, namespace_id: &str, target: Option<&WorkflowExecution>) -> bool {
    // It does not matter if the run ID is another one.
    task.workflow_key.namespace_id == namespace_id
        && target.is_some_and(|t| t.workflow_id == task.workflow_key.workflow_id)
}

/// The events use the current name of the target namespace, if there still is one.
fn target_of(
    namespace: Option<&Namespace>,
    name: &str,
    id: &str,
    execution: Option<&WorkflowExecution>,
) -> ExternalWorkflow {
    let (name, id) = namespace.map_or((name, id), |n| (n.name(), n.id()));
    ExternalWorkflow {
        namespace: name.to_owned(),
        namespace_id: id.to_owned(),
        execution: execution.cloned().unwrap_or_default(),
    }
}

/// A cancel request on its way. Give it back to [`WorkflowApi::finish_cancel`].
pub struct CancelTransfer {
    pub request: api::RequestCancelWorkflowExecutionRequest,
    target: ExternalWorkflow,
}

/// A signal on its way. Give it back to [`WorkflowApi::finish_signal`].
pub struct SignalTransfer {
    pub request: api::SignalWorkflowExecutionRequest,
    target: ExternalWorkflow,
    control: String,
}

impl SignalTransfer {
    /// Send this after a delivered signal is recorded. The target remembers the request ID until
    /// then, to recognize a second delivery.
    pub fn forget_request(&self) -> api::RemoveSignalMutableStateRequest {
        let signal = self.request.signal_request.as_ref();
        api::RemoveSignalMutableStateRequest {
            namespace_id: self.request.namespace_id.clone(),
            workflow_execution: Some(self.target.execution.clone()),
            request_id: signal.map_or_else(String::new, |s| s.request_id.clone()),
        }
    }
}

/// Why a cancel request failed for good, `None` if another attempt can succeed.
fn cancel_failure(error: &ServiceError) -> Option<CancelCause> {
    match error.kind() {
        ErrorKind::NotFound(_) => Some(CancelCause::ExternalWorkflowExecutionNotFound),
        ErrorKind::NamespaceNotFound(_) => Some(CancelCause::NamespaceNotFound),
        _ => None,
    }
}

fn signal_failure(error: &ServiceError) -> Option<SignalCause> {
    match error.kind() {
        ErrorKind::NotFound(_) => Some(SignalCause::ExternalWorkflowExecutionNotFound),
        ErrorKind::NamespaceNotFound(_) => Some(SignalCause::NamespaceNotFound),
        ErrorKind::InvalidArgument => Some(SignalCause::SignalCountLimitExceeded),
        _ => None,
    }
}

impl WorkflowApi {
    /// `None` if there is nothing to send, including requests that failed without being sent.
    pub async fn prepare_cancel_transfer(&self, task: &Task) -> Result<Option<CancelTransfer>> {
        let TaskKind::CancelExecution {
            initiated_event_id: id,
            version,
            ..
        } = task.kind
        else {
            return Err(Error::NotPorted("not a cancel transfer"));
        };
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        let is_global = state.namespace().is_global();
        let infos = state.pending().request_cancels().items();
        let info = infos
            .get(&id)
            .filter(|i| !is_global || i.version == version);
        let Some(request_id) = info.map(|i| i.cancel_request_id.clone()) else {
            lease.release()?;
            return Ok(None);
        };
        let event = loader(shard.as_ref())
            .request_cancel_initiated_event(state, id)
            .await?;
        let a = CancelInitiated::of(&event)?;
        let execution = a.workflow_execution.as_ref();
        let namespaces = &shard.services().namespaces;
        let namespace = find_namespace(namespaces, &a.namespace_id, &a.namespace).await?;
        let target = target_of(
            namespace.as_deref(),
            &a.namespace,
            &a.namespace_id,
            execution,
        );
        let cause = if namespace.is_none() {
            Some(CancelCause::NamespaceNotFound)
        } else if is_self(task, &target.namespace_id, execution) {
            Some(CancelCause::ExternalWorkflowExecutionNotFound)
        } else {
            None
        };
        if let Some(cause) = cause {
            state.add_request_cancel_external_failed(id, target, cause)?;
            state.schedule_workflow_task()?;
            super::child::persist(lease, shard.as_ref()).await?;
            return Ok(None);
        }
        let request = api::RequestCancelWorkflowExecutionRequest {
            namespace_id: target.namespace_id.clone(),
            cancel_request: Some(public::RequestCancelWorkflowExecutionRequest {
                namespace: target.namespace.clone(),
                workflow_execution: a.workflow_execution.clone(),
                identity: IDENTITY.into(),
                // The target ignores a second request with the same ID.
                request_id,
                reason: a.reason.clone(),
                ..Default::default()
            }),
            external_initiated_event_id: id,
            external_workflow_execution: Some(source_of(task)),
            child_workflow_only: a.child_workflow_only,
        };
        lease.release()?;
        Ok(Some(CancelTransfer { request, target }))
    }

    /// Records the answer of the target. Returns errors that need another attempt.
    pub async fn finish_cancel(
        &self,
        task: &Task,
        transfer: CancelTransfer,
        answer: std::result::Result<(), ServiceError>,
    ) -> Result<()> {
        let cause = match answer {
            Ok(()) => None,
            Err(error) => Some(cancel_failure(&error).ok_or(error)?),
        };
        let id = transfer.request.external_initiated_event_id;
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        if !state.pending().request_cancels().items().contains_key(&id) {
            return Err(Error::internal("unable to get request cancel info"));
        }
        match cause {
            None => state.add_external_workflow_cancel_requested(id, transfer.target)?,
            Some(cause) => state.add_request_cancel_external_failed(id, transfer.target, cause)?,
        };
        state.schedule_workflow_task()?;
        super::child::persist(lease, shard.as_ref()).await
    }

    /// Like [`Self::prepare_cancel_transfer`].
    pub async fn prepare_signal_transfer(&self, task: &Task) -> Result<Option<SignalTransfer>> {
        let TaskKind::SignalExecution {
            initiated_event_id: id,
            version,
            ..
        } = task.kind
        else {
            return Err(Error::NotPorted("not a signal transfer"));
        };
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        let is_global = state.namespace().is_global();
        let infos = state.pending().signals().items();
        let info = infos
            .get(&id)
            .filter(|i| !is_global || i.version == version);
        let Some(request_id) = info.map(|i| i.request_id.clone()) else {
            lease.release()?;
            return Ok(None);
        };
        let event = loader(shard.as_ref())
            .signal_initiated_event(state, id)
            .await?;
        let a = SignalInitiated::of(&event)?;
        let execution = a.workflow_execution.as_ref();
        let namespaces = &shard.services().namespaces;
        let namespace = find_namespace(namespaces, &a.namespace_id, &a.namespace).await?;
        let target = target_of(
            namespace.as_deref(),
            &a.namespace,
            &a.namespace_id,
            execution,
        );
        let cause = if namespace.is_none() {
            Some(SignalCause::NamespaceNotFound)
        } else if is_self(task, &target.namespace_id, execution) {
            Some(SignalCause::ExternalWorkflowExecutionNotFound)
        } else {
            None
        };
        if let Some(cause) = cause {
            state.add_signal_external_failed(id, target, a.control.clone(), cause)?;
            state.schedule_workflow_task()?;
            super::child::persist(lease, shard.as_ref()).await?;
            return Ok(None);
        }
        let request = api::SignalWorkflowExecutionRequest {
            namespace_id: target.namespace_id.clone(),
            signal_request: Some(public::SignalWorkflowExecutionRequest {
                namespace: target.namespace.clone(),
                workflow_execution: a.workflow_execution.clone(),
                identity: IDENTITY.into(),
                signal_name: a.signal_name.clone(),
                input: a.input.clone(),
                request_id,
                control: a.control.clone(),
                header: a.header.clone(),
                ..Default::default()
            }),
            external_workflow_execution: Some(source_of(task)),
            child_workflow_only: a.child_workflow_only,
        };
        let control = a.control.clone();
        lease.release()?;
        Ok(Some(SignalTransfer {
            request,
            target,
            control,
        }))
    }

    /// Records the answer of the target. True if the signal arrived: then send
    /// [`SignalTransfer::forget_request`].
    pub async fn finish_signal(
        &self,
        task: &Task,
        transfer: &SignalTransfer,
        answer: std::result::Result<(), ServiceError>,
    ) -> Result<bool> {
        let TaskKind::SignalExecution {
            initiated_event_id: id,
            ..
        } = task.kind
        else {
            return Err(Error::NotPorted("not a signal transfer"));
        };
        let cause = match answer {
            Ok(()) => None,
            Err(error) => Some(signal_failure(&error).ok_or(error)?),
        };
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        if !state.pending().signals().items().contains_key(&id) {
            return Err(Error::internal("unable to get signal info"));
        }
        let target = transfer.target.clone();
        let control = transfer.control.clone();
        match cause {
            None => state.add_external_workflow_signaled(id, target, control)?,
            Some(cause) => state.add_signal_external_failed(id, target, control, cause)?,
        };
        state.schedule_workflow_task()?;
        super::child::persist(lease, shard.as_ref()).await?;
        Ok(cause.is_none())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_permanent_answers_are_recorded() {
        let not_found = ServiceError::not_found("gone");
        assert_eq!(
            cancel_failure(&not_found),
            Some(CancelCause::ExternalWorkflowExecutionNotFound)
        );
        assert_eq!(
            signal_failure(&not_found),
            Some(SignalCause::ExternalWorkflowExecutionNotFound)
        );
        let invalid = ServiceError::invalid_argument("too many signals");
        assert_eq!(cancel_failure(&invalid), None);
        assert_eq!(
            signal_failure(&invalid),
            Some(SignalCause::SignalCountLimitExceeded)
        );
        let busy = ServiceError::unavailable("busy");
        assert_eq!(cancel_failure(&busy), None);
        assert_eq!(signal_failure(&busy), None);
    }

    #[test]
    fn run_ids_are_optional_but_valid() {
        assert!(!is_invalid_run_id(""));
        assert!(!is_invalid_run_id("5a3b1c52-0f0e-4c6e-9c43-9b2f6e1f7a10"));
        assert!(is_invalid_run_id("run"));
    }
}
