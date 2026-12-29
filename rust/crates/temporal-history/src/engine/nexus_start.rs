use super::*;
use temporal_chasm::type_id::generate_type_id;
use temporal_common::error::ErrorKind;
use temporal_persistence::{
    PersistenceError,
    manager::NexusEndpointManager,
    types::{CreateWorkflowMode, WorkflowKeyRequest},
};
use temporal_proto::temporal::api::{
    enums::v1::{NexusOperationIdConflictPolicy as Conflict, NexusOperationIdReusePolicy as Reuse},
    errordetails::v1::NexusOperationExecutionAlreadyStartedFailure,
    workflowservice::v1::{
        DescribeNexusOperationExecutionRequest, DescribeNexusOperationExecutionResponse,
        PollNexusOperationExecutionRequest, PollNexusOperationExecutionResponse,
        StartNexusOperationExecutionResponse as Response,
    },
};
use temporal_proto::temporal::server::api::persistence::v1::nexus_endpoint_target::Variant;
use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::StartNexusOperationRequest;

impl WorkflowApi {
    pub(crate) async fn describe_operation(
        &self,
        namespace: &str,
        request: DescribeNexusOperationExecutionRequest,
        deadline: Option<crate::time::Time>,
    ) -> Result<DescribeNexusOperationExecutionResponse> {
        use temporal_dynamicconfig::keys::nexus_operation::{LONG_POLL_BUFFER, LONG_POLL_TIMEOUT};
        let shard = self.shard()?;
        let mut key = WorkflowKey::new(namespace, &request.operation_id, &request.run_id);
        let archetype = generate_type_id("nexusoperation.operation");
        let long_poll = !request.long_poll_token.is_empty();
        let wait = async {
            loop {
                let mut lease = self.any_run(&shard, &key, archetype).await?;
                let state = lease.state().expect("loaded operation");
                key = state.workflow_key();
                let result = state.describe_operation(&request, &shard.services().metrics)?;
                lease.release()?;
                if let Some(response) = result {
                    return Ok(response);
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        };
        if !long_poll {
            return wait.await;
        }
        let timeout = LONG_POLL_TIMEOUT
            .get(&self.dynamic)
            .value(&request.namespace);
        let buffer = LONG_POLL_BUFFER
            .get(&self.dynamic)
            .value(&request.namespace);
        let budget = deadline.map_or(timeout, |end| {
            timeout.min(crate::time::sub(end, shard.now()) - buffer)
        });
        tokio::time::timeout(budget.to_std(), wait)
            .await
            .unwrap_or_else(|_| Ok(Default::default()))
    }

    pub(crate) async fn poll_operation(
        &self,
        namespace: &str,
        poll: PollNexusOperationExecutionRequest,
        deadline: Option<crate::time::Time>,
    ) -> Result<PollNexusOperationExecutionResponse> {
        use temporal_dynamicconfig::keys::nexus_operation::{LONG_POLL_BUFFER, LONG_POLL_TIMEOUT};
        let shard = self.shard()?;
        let timeout = LONG_POLL_TIMEOUT.get(&self.dynamic).value(&poll.namespace);
        let buffer = LONG_POLL_BUFFER.get(&self.dynamic).value(&poll.namespace);
        let budget = deadline.map_or(timeout, |end| {
            timeout.min(crate::time::sub(end, shard.now()) - buffer)
        });
        let mut key = WorkflowKey::new(namespace, &poll.operation_id, &poll.run_id);
        let archetype = generate_type_id("nexusoperation.operation");
        let wait = async {
            loop {
                let mut lease = self.any_run(&shard, &key, archetype).await?;
                let state = lease.state().expect("loaded operation");
                key = state.workflow_key();
                let result = state.poll_operation(poll.wait_stage(), &shard.services().metrics)?;
                lease.release()?;
                if let Some(response) = result {
                    return Ok(response);
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(budget.to_std(), wait)
            .await
            .unwrap_or_else(|_| Ok(Default::default()))
    }

    pub(crate) async fn start_operation(
        &self,
        mut input: StartNexusOperationRequest,
        endpoints: &NexusEndpointManager,
    ) -> Result<Response> {
        let namespace = input.namespace_id.as_str();
        validate_namespace(namespace)?;
        let start = input.frontend_request.as_mut().expect("validated request");
        let id = start.operation_id.as_str();
        if id.is_empty() || start.request_id.is_empty() {
            return Err(Error::invalid_argument("missing operation or request ID"));
        }
        if !start.links.is_empty() {
            return Err(Error::NotPorted("standalone Nexus links"));
        }
        let conflict = start.id_conflict_policy();
        let reuse = start.id_reuse_policy();
        if !matches!(conflict, Conflict::Fail | Conflict::UseExisting)
            || !matches!(reuse, Reuse::AllowDuplicate | Reuse::RejectDuplicate)
        {
            return Err(Error::NotPorted("unsupported standalone Nexus ID policy"));
        }
        let shard = self.shard()?;
        let ns = shard.services().namespaces.by_id(namespace).await?;
        let cluster = shard.current_cluster_name();
        if !ns.is_active_in(&cluster) {
            return Err(ServiceError::namespace_not_active(
                ns.name(),
                &cluster,
                ns.active_cluster_name(),
            )
            .into());
        }
        let entry = endpoints.get_nexus_endpoint(&input.endpoint_id).await?;
        let target = entry
            .endpoint
            .spec
            .as_ref()
            .and_then(|spec| spec.target.as_ref());
        match target.and_then(|target| target.variant.as_ref()) {
            Some(Variant::Worker(worker))
                if !worker.namespace_id.is_empty() && !worker.task_queue.is_empty() => {}
            Some(Variant::External(external)) if !external.url.is_empty() => {}
            _ => return Err(Error::invalid_argument("invalid Nexus endpoint target")),
        }
        if !start.completion_callbacks.is_empty() {
            use temporal_dynamicconfig::{converters::CallbackKind, keys::nexus_operation};
            use temporal_validation::callbacks::{Limits, Usage, Validator};
            if start
                .on_conflict_options
                .as_ref()
                .is_some_and(|o| o.attach_completion_callbacks)
            {
                return Err(Error::NotPorted("attach Nexus callbacks on conflict"));
            }
            let validator = Validator::new(
                Limits::new(&self.dynamic),
                shard.services().namespaces.clone(),
                shard.services().metrics.clone(),
            );
            let mut kinds = nexus_operation::ENABLED_CALLBACK_KINDS
                .get(&self.dynamic)
                .value(ns.name());
            kinds.retain(|kind| matches!(kind, CallbackKind::Nexus));
            validator
                .validate(ns.name(), &mut start.completion_callbacks, &kinds)
                .await?;
            // A fresh operation has no existing callbacks. Replays do not attach again.
            validator.validate_additions(
                ns.name(),
                &start.completion_callbacks,
                Usage::default(),
            )?;
        }
        let archetype = generate_type_id("nexusoperation.operation");
        let pointer = self
            .cache
            .acquire(
                WorkflowKey::new(namespace, id, ""),
                archetype,
                Priority::High,
            )
            .await?;
        let current = shard
            .get_current_execution(WorkflowKeyRequest {
                namespace_id: namespace.into(),
                workflow_id: id.into(),
                run_id: String::new(),
                archetype_id: archetype,
                shard_id: shard.shard_id(),
            })
            .await;
        let previous = match current {
            Ok(current) => {
                let key = WorkflowKey::new(namespace, id, &current.run_id);
                let mut lease = self.any_run(&shard, &key, archetype).await?;
                let state = lease.state().expect("loaded operation");
                let running = state.is_running();
                let start_request_id = state.execution_state().create_request_id.clone();
                let version = state.last_write_version()?;
                lease.release()?;
                let run_id = current.run_id;
                if start_request_id == start.request_id
                    || running && conflict == Conflict::UseExisting
                {
                    pointer.release()?;
                    return Ok(Response {
                        run_id,
                        started: false,
                    });
                }
                if running || reuse == Reuse::RejectDuplicate {
                    pointer.release()?;
                    let message = format!(
                        "nexus operation execution already started: request_id={start_request_id}, run_id={run_id}"
                    );
                    let detail = NexusOperationExecutionAlreadyStartedFailure {
                        start_request_id,
                        run_id,
                    };
                    return Err(ServiceError::new(
                        ErrorKind::NexusOperationExecutionAlreadyStarted(detail),
                        message,
                    )
                    .into());
                }
                Some((run_id, version))
            }
            Err(Error::Persistence(PersistenceError::NotFound(_))) => None,
            Err(error) => return Err(error),
        };
        let run_id = uuid::Uuid::new_v4().to_string();
        let mut state = MutableState::new(
            shard.clone(),
            (self.settings)(namespace),
            ns,
            id,
            &run_id,
            shard.now(),
        );
        state.create_operation(input, &shard.services().metrics)?;
        let mut lease = self
            .cache
            .acquire(state.workflow_key(), archetype, Priority::High)
            .await?;
        lease.install(state)?;
        let mode = if previous.is_some() {
            CreateWorkflowMode::UpdateCurrent
        } else {
            CreateWorkflowMode::BrandNew
        };
        let (previous_run_id, previous_last_write_version) = previous.unwrap_or_default();
        let write = Write::Create {
            mode,
            previous_run_id,
            previous_last_write_version,
            check_run_already_exists: false,
        };
        lease
            .persist(
                shard.as_ref(),
                write,
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        pointer.release()?;
        Ok(Response {
            run_id,
            started: true,
        })
    }
}
