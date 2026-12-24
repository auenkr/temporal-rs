//! Starting a Nexus operation without a workflow (`chasm/lib/nexusoperation/frontend.go` and
//! `validator.go`). The other methods are in `standalone.rs`.

use std::{collections::BTreeMap, sync::Arc};

use temporal_common::{
    error::ServiceError,
    go::{self, strconv::quote},
    metrics::{Handler, Tag, defs::nexus_operation::HEADER_PREFIX_USAGE_COUNTER},
    timestamp::{from_proto_duration, to_proto_duration, validate_and_cap},
};
use temporal_dynamicconfig::{
    Collection, Global, Namespace, Property, converters::CallbackKind, keys,
};
use temporal_nexus::header_prefixes::{self, Match};
use temporal_proto::temporal::{
    api::{
        enums::v1::{NexusOperationIdConflictPolicy, NexusOperationIdReusePolicy},
        workflowservice::v1::*,
    },
    server::chasm::lib::nexusoperation::proto::v1 as nexus,
};
use temporal_validation::size;
use tonic::Status;
use uuid::Uuid;

use super::{
    Context, WorkflowHandler, log_tags,
    standalone::Kind,
    standalone_activities::{check_length, check_on_conflict_options, check_size, invalid, len},
};

pub(super) struct Settings {
    callback_kinds: Property<Vec<CallbackKind>, Namespace>,
    disallowed_headers: Property<Vec<String>, Global>,
    max_header_size: Property<i64, Namespace>,
    max_operation_length: Property<i64, Namespace>,
    max_service_length: Property<i64, Namespace>,
    max_timeout: Property<go::Duration, Namespace>,
    rejected_prefixes: Property<Vec<String>, Namespace>,
    tracked_prefixes: Property<Vec<String>, Namespace>,
    metrics: Handler,
}

impl Settings {
    pub(super) fn new(config: &Arc<Collection>, metrics: Handler) -> Self {
        use keys::nexus_operation;
        Self {
            callback_kinds: nexus_operation::ENABLED_CALLBACK_KINDS.get(config),
            disallowed_headers: nexus_operation::DISALLOWED_OPERATION_HEADERS.get(config),
            max_header_size: nexus_operation::MAX_OPERATION_HEADER_SIZE.get(config),
            max_operation_length: nexus_operation::MAX_OPERATION_NAME_LENGTH.get(config),
            max_service_length: nexus_operation::MAX_SERVICE_NAME_LENGTH.get(config),
            max_timeout: nexus_operation::MAX_OPERATION_SCHEDULE_TO_CLOSE_TIMEOUT.get(config),
            rejected_prefixes: nexus_operation::REJECTED_HEADER_PREFIXES.get(config),
            tracked_prefixes: nexus_operation::TRACKED_HEADER_PREFIXES.get(config),
            metrics,
        }
    }

    fn check_target(
        &self,
        request: &StartNexusOperationExecutionRequest,
    ) -> Result<(), ServiceError> {
        let namespace = &request.namespace;
        if request.endpoint.is_empty() {
            return Err(invalid("endpoint is required"));
        }
        for (what, name, max) in [
            ("service", &request.service, &self.max_service_length),
            ("operation", &request.operation, &self.max_operation_length),
        ] {
            if name.is_empty() {
                return Err(invalid(format!("{what} is required")));
            }
            check_length(what, name, max.value(namespace))?;
        }
        Ok(())
    }

    /// `validateAndCapTimeouts`
    fn limit_timeouts(
        &self,
        request: &mut StartNexusOperationExecutionRequest,
    ) -> Result<(), ServiceError> {
        for (what, timeout) in [
            (
                "schedule_to_close_timeout",
                &mut request.schedule_to_close_timeout,
            ),
            (
                "schedule_to_start_timeout",
                &mut request.schedule_to_start_timeout,
            ),
            (
                "start_to_close_timeout",
                &mut request.start_to_close_timeout,
            ),
        ] {
            validate_and_cap(timeout.as_mut())
                .map_err(|error| invalid(format!("{what} is invalid: {error}")))?;
        }
        let mut limit = from_proto_duration(request.schedule_to_close_timeout.as_ref());
        let max = self.max_timeout.value(&request.namespace);
        if max > go::Duration::ZERO && (limit == go::Duration::ZERO || limit > max) {
            limit = max;
            request.schedule_to_close_timeout = Some(to_proto_duration(max));
        }
        if limit > go::Duration::ZERO {
            for timeout in [
                &mut request.schedule_to_start_timeout,
                &mut request.start_to_close_timeout,
            ] {
                if from_proto_duration(timeout.as_ref()) > limit {
                    *timeout = request.schedule_to_close_timeout;
                }
            }
        }
        Ok(())
    }

    /// `RecordHeaderPrefixUsage`
    fn record_prefixes(&self, namespace: &str, found: &[Match<'_>], rejected: bool) {
        let rejected_tag = if rejected { "true" } else { "false" };
        for Match { prefix, .. } in found {
            HEADER_PREFIX_USAGE_COUNTER.with(&self.metrics).record_with(
                1,
                &[
                    Tag::new("namespace", namespace),
                    Tag::new("request_source", "standalone"),
                    Tag::new("prefix", *prefix),
                    Tag::new("rejected", rejected_tag),
                ],
            );
        }
        let prefixes: Vec<_> = found.iter().map(|found| found.prefix).collect();
        tracing::warn!(
            { log_tags::WORKFLOW_NAMESPACE } = namespace,
            "header-prefixes" = ?prefixes,
            "header-keys" = ?header_prefixes::keys(found),
            request_source = "standalone",
            rejected,
            "Nexus Operation request header keys start with a tracked or rejected prefix."
        );
    }

    /// Returns the headers with keys in lower case.
    fn check_headers(
        &self,
        namespace: &str,
        headers: &BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, String>, ServiceError> {
        let disallowed = self.disallowed_headers.get();
        let mut size = 0;
        let mut lowered = BTreeMap::new();
        for (key, value) in headers {
            let lower = key.to_lowercase();
            size += lower.len() + value.len();
            if disallowed.contains(&lower) {
                let key = quote(key);
                return Err(invalid(format!(
                    "nexus_header contains a disallowed key: {key}"
                )));
            }
            lowered.insert(lower, value.clone());
        }
        if len(size) > self.max_header_size.value(namespace) {
            return Err(invalid("nexus_header exceeds size limit"));
        }
        let prefixes = self.rejected_prefixes.value(namespace);
        let rejected = header_prefixes::matches(&lowered, &prefixes);
        if !rejected.is_empty() {
            self.record_prefixes(namespace, &rejected, true);
            let keys = header_prefixes::keys(&rejected);
            let keys: Vec<_> = keys.into_iter().map(quote).collect();
            return Err(invalid(format!(
                "nexus_header contains keys with a rejected prefix: [{}]",
                keys.join(" ")
            )));
        }
        let prefixes = self.tracked_prefixes.value(namespace);
        let tracked = header_prefixes::matches(&lowered, &prefixes);
        if !tracked.is_empty() {
            self.record_prefixes(namespace, &tracked, false);
        }
        Ok(lowered)
    }
}

impl WorkflowHandler {
    /// `validateAndNormalizeStartRequest`
    async fn prepare_nexus_operation(
        &self,
        request: &mut StartNexusOperationExecutionRequest,
    ) -> Result<(), ServiceError> {
        let settings = &self.nexus_operations;
        let namespace = request.namespace.clone();
        let max = self.limits.max_id_length.get();
        if request.request_id.is_empty() {
            request.request_id = Uuid::new_v4().to_string();
        } else {
            check_length("request_id", &request.request_id, max)?;
        }
        Kind::Nexus.validate(&request.operation_id, "", None, max, 0)?;
        check_length("identity", &request.identity, max)?;
        settings.check_target(request)?;
        settings.limit_timeouts(request)?;

        let size = request.input.as_ref().map_or(0, size::payload);
        if len(size) > self.limits.blob_size_warn.value(&namespace) {
            tracing::warn!(
                { log_tags::WORKFLOW_NAMESPACE } = namespace,
                { log_tags::OPERATION_ID } = request.operation_id,
                { log_tags::BLOB_SIZE } = size,
                { log_tags::BLOB_SIZE_VIOLATION_OPERATION } = "StartNexusOperationExecution",
                "Nexus Start Operation input size exceeds the warning limit."
            );
        }
        let max_input = self.limits.blob_size_error.value(&namespace);
        check_size("input", "size", size, max_input)?;
        self.check_user_metadata(&namespace, request.user_metadata.as_ref())?;
        request.nexus_header = settings.check_headers(&namespace, &request.nexus_header)?;
        if request.search_attributes.is_some() {
            // Only checked here. The request keeps the aliases, as in Go.
            self.requests
                .unaliased_search_attributes(request.search_attributes.clone(), &namespace)
                .await?;
        }
        if !request.completion_callbacks.is_empty() {
            let kinds = settings.callback_kinds.value(&namespace);
            self.callbacks
                .validate(&namespace, &mut request.completion_callbacks, &kinds)
                .await?;
        }
        self.links
            .validate(&namespace, &request.links, &request.completion_callbacks)?;
        let on_conflict = request.on_conflict_options.unwrap_or_default();
        check_on_conflict_options(
            on_conflict.attach_request_id,
            on_conflict.attach_completion_callbacks,
            !request.completion_callbacks.is_empty() || !request.links.is_empty(),
        )?;
        if request.id_reuse_policy == NexusOperationIdReusePolicy::Unspecified as i32 {
            request.id_reuse_policy = NexusOperationIdReusePolicy::AllowDuplicate.into();
        }
        if request.id_conflict_policy == NexusOperationIdConflictPolicy::Unspecified as i32 {
            request.id_conflict_policy = NexusOperationIdConflictPolicy::Fail.into();
        }
        Ok(())
    }

    /// The ID of an endpoint. Waits for the endpoints to be loaded, but not longer than the caller.
    async fn endpoint_id(&self, context: &Context, name: &str) -> Result<String, Status> {
        let registry = self
            .endpoint_registry
            .as_ref()
            .ok_or_else(|| Status::unimplemented("Nexus endpoint registry unavailable"))?;
        let find = registry.by_name(name);
        let endpoint = match context.remaining() {
            None => find.await,
            Some(remaining) => tokio::time::timeout(remaining, find)
                .await
                .unwrap_or_else(|_| {
                    Err(ServiceError::deadline_exceeded("context deadline exceeded"))
                }),
        };
        Ok(endpoint?.id.clone())
    }

    pub(super) async fn start_nexus_operation_execution(
        &self,
        context: Context,
        mut request: StartNexusOperationExecutionRequest,
    ) -> Result<StartNexusOperationExecutionResponse, Status> {
        self.check_standalone(Kind::Nexus, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        self.prepare_nexus_operation(&mut request).await?;
        let endpoint_id = self.endpoint_id(&context, &request.endpoint).await?;
        let client = self
            .nexus_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone nexus client unavailable"))?;
        let response = client
            .start_nexus_operation(context.call(nexus::StartNexusOperationRequest {
                namespace_id,
                endpoint_id,
                frontend_request: Some(request),
            }))
            .await?;
        Ok(response.into_inner().frontend_response.unwrap_or_default())
    }
}
