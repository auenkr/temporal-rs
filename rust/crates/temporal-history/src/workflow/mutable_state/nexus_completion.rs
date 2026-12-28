//! Bind the CHASM workflow operation to the transaction holding its History lease.
use super::chasm_backend::Backend;
use temporal_chasm::component_ref::ComponentRef;
use temporal_chasm::context::Intent;
use temporal_chasm::live::Tree;
use temporal_chasm::registry::Registry;
use temporal_chasm::{callback, nexus_operation, scheduler as schedule, visibility, workflow};
use temporal_common::metrics::Handler;
use temporal_proto::temporal::api::common::v1::{Memo, Payload, SearchAttributes};
use temporal_proto::temporal::api::enums::v1::NexusOperationWaitStage;
use temporal_proto::temporal::api::workflowservice::v1::{
    DescribeNexusOperationExecutionRequest, DescribeNexusOperationExecutionResponse,
    PollNexusOperationExecutionResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::ChasmNexusCompletion;
use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::StartNexusOperationRequest;

use super::*;
use crate::engine::nexus_cancel::{Delivery, Outcome};
use crate::tasks::Chasm;

impl MutableState {
    pub(crate) fn terminate_for_delete(
        &mut self,
        identity: String,
        reason: String,
        metrics: &Handler,
    ) -> Result<()> {
        let archetype = self.root_archetype();
        if archetype == temporal_chasm::type_id::workflow_archetype_id() {
            return Err(Error::internal(
                "workflow root Terminate should not be called",
            ));
        }
        if archetype == super::standalone::archetype() {
            return self.terminate_standalone(reason, identity, String::new());
        }
        if archetype == temporal_chasm::concurrency::archetype() {
            let limiter = self.limiter()?;
            self.store_limiter(&limiter, None)?;
            self.update_state_status(State::Completed, Status::Terminated)?;
        } else {
            if archetype != schedule::archetype()
                && archetype
                    != temporal_chasm::type_id::generate_type_id("nexusoperation.operation")
            {
                return Err(Error::NotPorted("unsupported CHASM deletion archetype"));
            }
            let (mut tree, mut backend) = self.operation_tree(metrics)?;
            tree.set_delete_after_close(true);
            tree.terminate(
                &mut backend,
                &temporal_chasm::component::TerminateRequest {
                    identity,
                    reason,
                    ..Default::default()
                },
                "delete_execution",
            )?;
            Self::commit_tree(tree, &mut backend)?;
        }
        self.execution_info.close_time = Some(to_proto_timestamp(self.now()));
        Ok(())
    }

    pub(crate) fn describe_operation(
        &mut self,
        request: &DescribeNexusOperationExecutionRequest,
        metrics: &Handler,
    ) -> Result<Option<DescribeNexusOperationExecutionResponse>> {
        let transitions = self.execution_info.state_transition_count;
        // Match a Go reload: standalone operations have no workflow pending maps.
        // Include each path and the wire framing of ChasmNode and its DataBlob
        // without cloning the operation's input or result on every long poll.
        fn field(len: usize) -> usize {
            1 + prost::length_delimiter_len(len) + len
        }
        let mut size = size_of(&self.execution_info, &self.execution_state);
        for (path, node) in &self.chasm_nodes {
            size += (path.len() + field(node.metadata.encoded_len())) as i64;
            if let Some(blob) = &node.data {
                let encoding = if blob.encoding_type as i32 == 0 { 0 } else { 2 };
                let data = if blob.data.is_empty() {
                    0
                } else {
                    field(blob.data.len())
                };
                size += field(encoding + data) as i64;
            }
        }
        let (tree, backend) = self.operation_tree(metrics)?;
        Ok(tree.read::<nexus_operation::Operation, _>(
            &backend,
            &ComponentRef::default(),
            |ctx, root| nexus_operation::describe(ctx, root, request, transitions, size),
        )?)
    }

    pub(crate) fn poll_operation(
        &mut self,
        stage: NexusOperationWaitStage,
        metrics: &Handler,
    ) -> Result<Option<PollNexusOperationExecutionResponse>> {
        let (tree, backend) = self.operation_tree(metrics)?;
        let response = tree.read::<nexus_operation::Operation, _>(
            &backend,
            &ComponentRef::default(),
            |ctx, root| {
                if nexus_operation::is_wait_stage_reached(ctx.data(root)?.status(), stage) {
                    return nexus_operation::poll_response(ctx, root).map(Some);
                }
                Ok(None)
            },
        )?;
        Ok(response)
    }

    pub(crate) fn complete_chasm_operation(
        &mut self,
        reference: &ComponentRef,
        completion: ChasmNexusCompletion,
        metrics: &Handler,
        invoked: &mut bool,
    ) -> Result<()> {
        if self.chasm_nodes.is_empty() {
            return Err(Error::not_found("component not found"));
        }
        let (mut tree, mut backend) = self.operation_tree(metrics)?;
        tree.update(
            &mut backend,
            reference,
            Intent::Progress,
            |ctx, operation| {
                *invoked = true;
                nexus_operation::handle_completion(ctx, operation, completion)
            },
        )?;
        Self::commit_tree(tree, &mut backend)?;
        if reference.archetype_id != temporal_chasm::type_id::workflow_archetype_id() {
            self.finish_operation_close()?;
        }
        Ok(())
    }

    fn finish_operation_close(&mut self) -> Result<()> {
        if self.execution_state.state() == State::Completed && self.execution_state_updated {
            let now = self.now();
            self.execution_info.close_time = Some(to_proto_timestamp(now));
            self.add_task(self.delete_history_event_task(now, self.retention()?)?);
        }
        Ok(())
    }

    fn operation_registry() -> Result<Arc<Registry>> {
        let mut registry = Registry::default();
        for library in [
            workflow::library(),
            nexus_operation::library(|_| false),
            callback::library(),
            visibility::library(),
            schedule::library(),
        ] {
            registry.register(library).map_err(Error::internal)?;
        }
        Ok(Arc::new(registry))
    }

    pub(crate) fn create_operation(
        &mut self,
        input: StartNexusOperationRequest,
        metrics: &Handler,
    ) -> Result<()> {
        let data = nexus_operation::standalone(&input, self.now());
        let start = input.frontend_request.expect("validated request");
        self.attach_request_id(&start.request_id, EventType::WorkflowExecutionStarted, 0);
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::create::<nexus_operation::Operation>(
            Self::operation_registry()?,
            &backend,
            data,
        )?;
        tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| nexus_operation::initialize_standalone(ctx, root, start, |_| Ok(())),
        )?;
        Self::commit_tree(tree, &mut backend)
    }

    fn operation_tree<'a>(&'a mut self, metrics: &'a Handler) -> Result<(Tree, Backend<'a>)> {
        let nodes = self.chasm_nodes.clone();
        let backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let registry = Self::operation_registry()?;
        let tree = Tree::load(registry, &backend, nodes)?;
        Ok((tree, backend))
    }

    pub(crate) fn chasm_visibility(
        &mut self,
        task: &Chasm,
        metrics: &Handler,
    ) -> Result<Option<(SearchAttributes, Option<Memo>)>> {
        use temporal_chasm::component::Component;
        use temporal_chasm::live::SideEffectTaskState;
        use temporal_searchattribute::{encode_keyword, encode_value};
        let info = &task.info;
        if info.type_id != visibility::task_id() || self.root_archetype() != info.archetype_id {
            return Err(Error::NotPorted("unsupported CHASM visibility task"));
        }
        let (tree, backend) = self.operation_tree(metrics)?;
        if tree.check_side_effect_task(&backend, info, &Default::default())?
            != SideEffectTaskState::Valid
        {
            return Ok(None);
        }
        let reference = ComponentRef {
            path: info.path.clone(),
            ..Default::default()
        };
        let custom = tree.read(&backend, &reference, visibility::search_attributes)?;
        let ns = backend.state.namespace();
        let mapper = ns.custom_search_attributes_mapper();
        let mut fields = visibility::Fields::new();
        for (alias, value) in custom {
            if let Ok(name) = mapper.field(&alias, ns.name()) {
                fields.insert(name.to_owned(), value);
            }
        }
        let root = ComponentRef::default();
        let mut memo = Memo::default();
        let user = tree.read(&backend, &reference, visibility::memo)?;
        if !user.is_empty() {
            memo.fields.insert(
                "__user__".into(),
                visibility_payload(&Memo { fields: user })?,
            );
        }
        let attrs = if info.archetype_id == schedule::archetype() {
            if let Some(list) = tree.read(&backend, &root, schedule::list_info)? {
                memo.fields
                    .insert("__chasm__".into(), visibility_payload(&list)?);
            }
            tree.read(&backend, &root, schedule::Scheduler::search_attributes)?
        } else {
            tree.read(
                &backend,
                &root,
                nexus_operation::Operation::search_attributes,
            )?
        };
        for attr in attrs.unwrap_or_default() {
            fields.insert(
                attr.key.field.into(),
                encode_value(Some(&attr.value), attr.key.value_type)
                    .map_err(|e| Error::internal(e.to_string()))?,
            );
        }
        fields.insert(
            "TemporalNamespaceDivision".into(),
            encode_keyword(&info.archetype_id.to_string()),
        );
        Ok(Some((
            SearchAttributes {
                indexed_fields: fields,
            },
            (!memo.fields.is_empty()).then_some(memo),
        )))
    }

    pub(crate) fn operation_callback(
        &mut self,
        task: &Chasm,
        metrics: &Handler,
    ) -> Result<Option<crate::engine::callback::CallbackInvocation>> {
        use temporal_proto::temporal::api::common::v1::{Link,link};
        use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::callback::Variant;
        use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::OperationStatus;
        use temporal_proto::temporal::api::workflowservice::v1::poll_nexus_operation_execution_response::Outcome;
        let (tree, backend) = self.operation_tree(metrics)?;
        let Some(reference) = Self::valid_invocation(&tree, &backend, task)? else {
            return Ok(None);
        };
        let cb = tree.read::<callback::Callback, _>(&backend, &reference, |ctx, h| {
            Ok(ctx.data(h)?.clone())
        })?;
        let Some(Variant::Nexus(nexus)) = cb.callback.and_then(|c| c.variant) else {
            return Err(Error::NotPorted("standalone callback variant"));
        };
        let (scheduled, status, outcome) = tree.read::<nexus_operation::Operation, _>(
            &backend,
            &ComponentRef::default(),
            |ctx, h| {
                let op = ctx.data(h)?;
                Ok((
                    op.scheduled_time,
                    op.status(),
                    nexus_operation::outcome(ctx, h)?,
                ))
            },
        )?;
        let (result, failure) = match outcome {
            Some(Outcome::Result(payload)) => (Some(payload), None),
            Some(Outcome::Failure(failure)) => {
                (None, Some((status == OperationStatus::Canceled, failure)))
            }
            None if status == OperationStatus::Succeeded => (None, None),
            None => return Err(Error::internal("missing standalone outcome")),
        };
        let key = backend.state.workflow_key();
        let start = crate::time::time_value(scheduled.as_ref());
        let close = crate::time::time_value(backend.state.execution_info().close_time.as_ref());
        Ok(Some(crate::engine::callback::CallbackInvocation {
            internal: None,
            link: Some(Link {
                variant: Some(link::Variant::NexusOperation(link::NexusOperation {
                    namespace: backend.state.namespace().name().into(),
                    operation_id: key.workflow_id.clone(),
                    run_id: key.run_id.clone(),
                })),
            }),
            start_time: start.format("%a, %d %b %Y %H:%M:%S GMT").to_string(),
            close_time: close.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            url: nexus.url,
            headers: nexus.header,
            result,
            failure,
            request_id: cb.request_id,
            attempt: cb.attempt,
            workflow_key: key,
        }))
    }

    fn valid_invocation(
        tree: &Tree,
        backend: &Backend<'_>,
        task: &Chasm,
    ) -> Result<Option<ComponentRef>> {
        if task.info.type_id != temporal_chasm::type_id::generate_type_id("callback.invoke")
            || task.info.archetype_id != backend.state.root_archetype()
        {
            return Err(Error::NotPorted("unsupported standalone outbound task"));
        }
        if tree.check_side_effect_task(backend, &task.info, &Default::default())?
            != temporal_chasm::live::SideEffectTaskState::Valid
        {
            return Ok(None);
        }
        Ok(Some(ComponentRef {
            path: task.info.path.clone(),
            ..Default::default()
        }))
    }

    pub(crate) fn save_operation_callback(
        &mut self,
        task: &Chasm,
        metrics: &Handler,
        outcome: callback::Outcome,
        policy: &dyn temporal_common::backoff::RetryPolicy<String>,
    ) -> Result<bool> {
        let (mut tree, mut backend) = self.operation_tree(metrics)?;
        let Some(reference) = Self::valid_invocation(&tree, &backend, task)? else {
            return Ok(false);
        };
        tree.update(&mut backend, &reference, Intent::Progress, |ctx, h| {
            callback::save_result(ctx, h, outcome, policy)
        })?;
        Self::commit_tree(tree, &mut backend)?;
        Ok(true)
    }

    pub(crate) fn terminate_operation(
        &mut self,
        request: temporal_chasm::component::TerminateRequest,
        metrics: &Handler,
    ) -> Result<()> {
        use temporal_chasm::component::Component;
        let running = self.is_running();
        let (mut tree, mut backend) = self.operation_tree(metrics)?;
        tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| nexus_operation::Operation::terminate(ctx, root, &request),
        )?;
        Self::commit_tree(tree, &mut backend)?;
        if running {
            self.finish_operation_close()?;
        }
        Ok(())
    }

    pub(crate) fn request_operation_cancel(
        &mut self,
        cancel: temporal_proto::temporal::api::workflowservice::v1::RequestCancelNexusOperationExecutionRequest,
        metrics: &Handler,
    ) -> Result<Option<String>> {
        use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::CancellationState;
        let (mut tree, mut backend) = self.operation_tree(metrics)?;
        let endpoint = tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| {
                let request = CancellationState {
                    request_id: cancel.request_id,
                    identity: cancel.identity,
                    reason: cancel.reason,
                    requested_time: Some(to_proto_timestamp(ctx.now())),
                    ..Default::default()
                };
                if !nexus_operation::request_cancel_if_new(ctx, root, request)? {
                    return Ok(None);
                }
                Ok(Some(ctx.data(root)?.endpoint_id.clone()))
            },
        )?;
        if endpoint.is_some() || backend.state.is_running() {
            Self::commit_tree(tree, &mut backend)?;
        }
        Ok(endpoint)
    }

    #[allow(deprecated)]
    pub(crate) fn operation_delivery(
        &mut self,
        task: &Chasm,
        metrics: &Handler,
    ) -> Result<Option<Delivery>> {
        use crate::time::{Duration, from_proto_duration, sub, time_value};
        use temporal_chasm::type_id::generate_type_id;
        use temporal_nexus::{CALLBACK_TOKEN_HEADER, callback_token, client::SYSTEM_CALLBACK_URL};
        use temporal_proto::temporal::api::nexus::v1::{
            CancelOperationRequest, StartOperationRequest, request::Variant,
        };
        use temporal_proto::temporal::server::api::token::v1::NexusOperationCompletion;
        if !self.is_running() {
            return Ok(None);
        }
        let (tree, backend) = self.operation_tree(metrics)?;
        if tree.check_side_effect_task(&backend, &task.info, &Default::default())?
            != temporal_chasm::live::SideEffectTaskState::Valid
        {
            return Ok(None);
        }
        let request = tree.read::<nexus_operation::Operation, _>(
            &backend,
            &ComponentRef::default(),
            |ctx, root| {
                let operation = ctx.data(root)?;
                let data = ctx
                    .data_field(root, nexus_operation::REQUEST_DATA)?
                    .ok_or_else(|| {
                        temporal_common::error::ServiceError::internal("missing operation request")
                    })?;
                let left = |timeout: Option<&prost_types::Duration>, since| {
                    let timeout = from_proto_duration(timeout);
                    (timeout > Duration::ZERO).then(|| timeout - sub(ctx.now(), time_value(since)))
                };
                let starting = task.info.type_id == generate_type_id("nexusoperation.invocation");
                let variant = if starting {
                    let token = callback_token::encode(&NexusOperationCompletion {
                        request_id: operation.request_id.clone(),
                        component_ref: ctx.reference(root)?.serialize().into(),
                        ..Default::default()
                    });
                    Variant::StartOperation(StartOperationRequest {
                        service: operation.service.clone(),
                        operation: operation.operation.clone(),
                        request_id: operation.request_id.clone(),
                        callback: SYSTEM_CALLBACK_URL.into(),
                        callback_header: [(CALLBACK_TOKEN_HEADER.into(), token)].into(),
                        payload: data.input.clone(),
                        links: Vec::new(),
                    })
                } else {
                    Variant::CancelOperation(CancelOperationRequest {
                        service: operation.service.clone(),
                        operation: operation.operation.clone(),
                        operation_id: operation.operation_token.clone(),
                        operation_token: operation.operation_token.clone(),
                    })
                };
                let start_to_close = operation.start_to_close_timeout.as_ref();
                Ok(Delivery {
                    endpoint_id: operation.endpoint_id.clone(),
                    endpoint: operation.endpoint.clone(),
                    variant,
                    header: data.nexus_header.clone(),
                    start_to_close: if starting {
                        start_to_close.map(|value| from_proto_duration(Some(value)))
                    } else {
                        left(start_to_close, operation.started_time.as_ref())
                    },
                    schedule_to_start: left(
                        operation.schedule_to_start_timeout.as_ref(),
                        operation.scheduled_time.as_ref(),
                    ),
                    schedule_to_close: left(
                        operation.schedule_to_close_timeout.as_ref(),
                        operation.scheduled_time.as_ref(),
                    ),
                })
            },
        )?;
        Ok(Some(request))
    }

    pub(crate) fn save_operation_delivery(
        &mut self,
        task: &Chasm,
        metrics: &Handler,
        outcome: Outcome,
        policy: &dyn temporal_common::backoff::RetryPolicy<()>,
    ) -> Result<bool> {
        if !self.is_running() {
            return Ok(false);
        }
        let (mut tree, mut backend) = self.operation_tree(metrics)?;
        if tree.check_side_effect_task(&backend, &task.info, &Default::default())?
            != temporal_chasm::live::SideEffectTaskState::Valid
        {
            return Ok(false);
        }
        let reference = ComponentRef {
            path: task.info.path.clone(),
            ..Default::default()
        };
        match outcome {
            Outcome::Start(result) => {
                tree.update(&mut backend, &reference, Intent::Progress, |ctx, root| {
                    nexus_operation::save_invocation_result(ctx, root, result, policy)
                })?;
            }
            Outcome::Cancel(result) => {
                tree.update(&mut backend, &reference, Intent::Progress, |ctx, cancel| {
                    nexus_operation::cancellation::save_result(ctx, cancel, result, policy)
                })?;
            }
        }
        Self::commit_tree(tree, &mut backend)?;
        self.finish_operation_close()?;
        Ok(true)
    }

    pub(crate) fn resume_operation_timers(
        &mut self,
        visibility: Time,
        metrics: &Handler,
    ) -> Result<bool> {
        use temporal_chasm::type_id::generate_type_id;
        use temporal_proto::temporal::server::api::persistence::v1::chasm_node_metadata::Attributes;
        let supported = [
            "callback.backoff",
            "nexusoperation.scheduleToStartTimeout",
            "nexusoperation.startToCloseTimeout",
            "nexusoperation.scheduleToCloseTimeout",
            "nexusoperation.cancellationBackoff",
            "nexusoperation.invocationBackoff",
        ]
        .map(generate_type_id);
        let mut first = None;
        for node in self.chasm_nodes.values() {
            let Some(Attributes::ComponentAttributes(attrs)) = &node.metadata.attributes else {
                continue;
            };
            for task in &attrs.pure_tasks {
                if !supported.contains(&task.type_id) {
                    return Err(Error::NotPorted("unsupported standalone operation timer"));
                }
                let at = crate::time::time_value(task.scheduled_time.as_ref());
                first = Some(first.map_or(at, |t: Time| t.min(at)));
            }
        }
        let Some(at) = first.filter(|t| *t <= visibility) else {
            return Ok(false);
        };
        let now = self.now();
        if at > now {
            return Err(Error::unavailable("standalone operation timer not due"));
        }
        let (mut tree, mut backend) = self.operation_tree(metrics)?;
        if tree.run_due_pure_tasks(&mut backend, now)? == 0 {
            return Ok(false);
        }
        Self::commit_tree(tree, &mut backend)?;
        self.finish_operation_close()?;
        Ok(true)
    }
}

fn visibility_payload<T: prost::Message + prost::Name>(value: &T) -> Result<Payload> {
    use temporal_common::payload::{self, ENCODING, MESSAGE_TYPE, encoding};
    let mut data = payload::from_bytes(temporal_persistence::serialization::json::encode(value)?);
    data.metadata
        .insert(ENCODING.into(), encoding::PROTO_JSON.into());
    data.metadata
        .insert(MESSAGE_TYPE.into(), T::full_name().into());
    Ok(data)
}
