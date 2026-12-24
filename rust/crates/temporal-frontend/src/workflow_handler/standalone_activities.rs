//! Starting, reading and changing activities without a workflow (`chasm/lib/activity/frontend.go` and
//! `validator.go`). The history service owns their state.

use std::{collections::HashSet, sync::Arc};

use prost_types::Duration;
use temporal_common::{
    error::ServiceError,
    go, retry_policy,
    timestamp::{from_proto_duration, to_proto_duration, validate_and_cap},
    tqid,
};
use temporal_dynamicconfig::{Collection, Namespace, Property, converters::CallbackKind, keys};
use temporal_proto::temporal::{
    api::{
        activity::v1::ActivityOptions,
        common::v1::{Priority, RetryPolicy},
        enums::v1::{ActivityIdConflictPolicy, ActivityIdReusePolicy},
        sdk::v1::UserMetadata,
        workflowservice::v1::*,
    },
    server::chasm::lib::activity::proto::v1 as activity,
};
use temporal_validation::{priorities, size, workflow::retry_settings};
use tonic::Status;
use uuid::Uuid;

use super::{ActivityService, Context, WorkflowHandler, log_tags};
use crate::{errors, field_mask};

pub(super) struct Settings {
    callbacks: Property<bool, Namespace>,
    callback_kinds: Property<Vec<CallbackKind>, Namespace>,
    eager_start: Property<bool, Namespace>,
    operator_commands: Property<bool, Namespace>,
    retry_policy: Property<keys::DefaultRetrySettings, Namespace>,
    start_delay: Property<bool, Namespace>,
    max_details_size: Property<i64, Namespace>,
    max_summary_size: Property<i64, Namespace>,
}

impl Settings {
    pub(super) fn new(config: &Arc<Collection>) -> Self {
        use keys::activity;
        Self {
            callbacks: activity::ENABLE_CALLBACKS.get(config),
            callback_kinds: activity::ENABLED_CALLBACK_KINDS.get(config),
            eager_start: activity::ENABLE_EAGER_START.get(config),
            operator_commands: activity::ENABLE_STANDALONE_ACTIVITY_OPERATOR_COMMANDS.get(config),
            retry_policy: keys::DEFAULT_ACTIVITY_RETRY_POLICY.get(config),
            start_delay: activity::START_DELAY_ENABLED.get(config),
            max_details_size: keys::MAX_USER_METADATA_DETAILS_SIZE.get(config),
            max_summary_size: keys::MAX_USER_METADATA_SUMMARY_SIZE.get(config),
        }
    }
}

/// The paths that an update of options may have, as `ConvertPathToCamel` writes them.
const UPDATE_PATHS: [&str; 15] = [
    "taskQueue.name",
    "scheduleToCloseTimeout",
    "scheduleToStartTimeout",
    "startToCloseTimeout",
    "heartbeatTimeout",
    "priority",
    "priority.priorityKey",
    "priority.fairnessKey",
    "priority.fairnessWeight",
    "retryPolicy",
    "retryPolicy.initialInterval",
    "retryPolicy.backoffCoefficient",
    "retryPolicy.maximumInterval",
    "retryPolicy.maximumAttempts",
    "startDelay",
];

pub(super) fn invalid(message: impl Into<String>) -> ServiceError {
    ServiceError::invalid_argument(message.into())
}

pub(super) fn len(size: usize) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}

pub(super) fn check_size(
    what: &str,
    limit_of: &str,
    size: usize,
    max: i64,
) -> Result<(), ServiceError> {
    let size = len(size);
    if size > max {
        return Err(invalid(format!(
            "{what} exceeds {limit_of} limit. Length={size} Limit={max}"
        )));
    }
    Ok(())
}

pub(super) fn check_length(what: &str, value: &str, max: i64) -> Result<(), ServiceError> {
    check_size(what, "length", value.len(), max)
}

fn check_run_id(id: &str) -> Result<(), ServiceError> {
    if !id.is_empty() && Uuid::parse_str(id).is_err() {
        return Err(invalid("invalid run id: must be a valid UUID"));
    }
    Ok(())
}

fn check_activity_id(id: &str, max: i64) -> Result<(), ServiceError> {
    if id.is_empty() {
        return Err(invalid("activity ID is required"));
    }
    check_length("activity ID", id, max)
}

/// The checks that all commands for operators begin with.
fn check_command(
    request_id: &mut String,
    activity_id: &str,
    identity: &str,
    run_id: &str,
    max: i64,
) -> Result<(), ServiceError> {
    if request_id.is_empty() {
        *request_id = Uuid::new_v4().to_string();
    }
    check_length("request ID", request_id, max)?;
    check_activity_id(activity_id, max)?;
    check_length("identity", identity, max)?;
    check_run_id(run_id)
}

/// Rejects a negative duration, and lowers one that is too long to be stored.
fn check_duration(what: &str, duration: Option<&mut Duration>) -> Result<(), ServiceError> {
    validate_and_cap(duration).map_err(|error| invalid(format!("invalid {what}: {error}")))
}

fn is_set(duration: Option<&Duration>) -> bool {
    from_proto_duration(duration) > go::Duration::ZERO
}

/// `MinDurationPtr`, for which a missing duration is zero.
fn shorter(a: Option<&Duration>, b: Option<&Duration>) -> Option<Duration> {
    let shorter = from_proto_duration(a).min(from_proto_duration(b));
    Some(to_proto_duration(shorter))
}

/// `validateAndNormalizeTimeouts` for an activity that no run of a workflow limits.
fn normalize_timeouts(
    id: &str,
    activity_type: &str,
    options: &mut ActivityOptions,
) -> Result<(), ServiceError> {
    check_duration(
        "ScheduleToCloseTimeout",
        options.schedule_to_close_timeout.as_mut(),
    )?;
    check_duration(
        "ScheduleToStartTimeout",
        options.schedule_to_start_timeout.as_mut(),
    )?;
    check_duration(
        "StartToCloseTimeout",
        options.start_to_close_timeout.as_mut(),
    )?;
    check_duration("HeartbeatTimeout", options.heartbeat_timeout.as_mut())?;

    let limit = options.schedule_to_close_timeout;
    let limited = |timeout: Option<Duration>| {
        if is_set(timeout.as_ref()) {
            shorter(timeout.as_ref(), limit.as_ref())
        } else {
            limit
        }
    };
    if is_set(limit.as_ref()) {
        options.schedule_to_start_timeout = limited(options.schedule_to_start_timeout);
        options.start_to_close_timeout = limited(options.start_to_close_timeout);
    } else if is_set(options.start_to_close_timeout.as_ref()) {
        let unlimited = Some(Duration::default());
        options.schedule_to_close_timeout = unlimited;
        if !is_set(options.schedule_to_start_timeout.as_ref()) {
            options.schedule_to_start_timeout = unlimited;
        }
    } else {
        return Err(invalid(format!(
            "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId={id} ActivityType={activity_type}"
        )));
    }
    options.heartbeat_timeout = shorter(
        options.heartbeat_timeout.as_ref(),
        options.start_to_close_timeout.as_ref(),
    );
    Ok(())
}

pub(super) fn check_on_conflict_options(
    attach_request_id: bool,
    attach_callbacks: bool,
    has_attachments: bool,
) -> Result<(), ServiceError> {
    if attach_callbacks && !attach_request_id {
        return Err(invalid(
            "on_conflict_options: attach_completion_callbacks requires attach_request_id to be set",
        ));
    }
    if attach_request_id && !has_attachments {
        return Err(invalid(
            "on_conflict_options: attach_request_id requires at least one completion callback or link",
        ));
    }
    Ok(())
}

impl WorkflowHandler {
    fn activity_service(&self) -> Result<&Arc<dyn ActivityService>, Status> {
        self.activity_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone activity client unavailable"))
    }

    fn check_activities_enabled(&self, namespace: &str) -> Result<(), ServiceError> {
        if !self.limits.standalone_activities.value(namespace) {
            return Err(errors::standalone_activities_disabled());
        }
        Ok(())
    }

    /// Activities of workflows can always be changed.
    fn check_commands_enabled(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<(), ServiceError> {
        if !workflow_id.is_empty() {
            return Ok(());
        }
        self.check_activities_enabled(namespace)?;
        if !self.activities.operator_commands.value(namespace) {
            return Err(ServiceError::unimplemented(
                "Standalone activity operator commands are disabled",
            ));
        }
        Ok(())
    }

    fn ensure_activity_retry_policy(
        &self,
        namespace: &str,
        policy: &mut RetryPolicy,
    ) -> Result<(), ServiceError> {
        let defaults = retry_settings(&self.activities.retry_policy.value(namespace));
        retry_policy::ensure_defaults(policy, &defaults);
        retry_policy::validate(Some(policy))
    }

    /// `ValidateAndNormalizeStandaloneActivity`.
    fn normalize_activity(
        &self,
        namespace: &str,
        id: &str,
        activity_type: &str,
        options: &mut ActivityOptions,
        priority: Option<&Priority>,
    ) -> Result<(), ServiceError> {
        let max = self.limits.max_id_length.get();
        tqid::normalize_and_validate_user_defined(options.task_queue.as_mut(), "", "", max)?;
        if id.is_empty() {
            return Err(invalid("activityId is not set"));
        }
        if activity_type.is_empty() {
            return Err(invalid("activityType is not set"));
        }
        if let Some(policy) = &mut options.retry_policy {
            self.ensure_activity_retry_policy(namespace, policy)?;
        }
        check_length("activityId", id, max)?;
        check_length("activityType", activity_type, max)?;
        priorities::validate(priority)
            .map_err(|error| invalid(format!("invalid priorities: {}", error.message())))?;
        normalize_timeouts(id, activity_type, options)
    }

    fn check_activity_input(
        &self,
        request: &StartActivityExecutionRequest,
    ) -> Result<(), ServiceError> {
        let namespace = &request.namespace;
        let size = len(size::optional_payloads(request.input.as_ref()));
        if size > self.limits.blob_size_warn.value(namespace) {
            tracing::warn!(
                { log_tags::WORKFLOW_NAMESPACE } = namespace,
                { log_tags::ACTIVITY_ID } = request.activity_id,
                { log_tags::ACTIVITY_SIZE } = size,
                { log_tags::BLOB_SIZE_VIOLATION_OPERATION } = "StartActivityExecution",
                "Activity blob size exceeds the warning limit."
            );
        }
        if size > self.limits.blob_size_error.value(namespace) {
            return Err(invalid("input exceeds length limit"));
        }
        Ok(())
    }

    pub(super) fn check_user_metadata(
        &self,
        namespace: &str,
        metadata: Option<&UserMetadata>,
    ) -> Result<(), ServiceError> {
        let Some(metadata) = metadata else {
            return Ok(());
        };
        let settings = &self.activities;
        for (what, payload, max) in [
            ("summary", &metadata.summary, &settings.max_summary_size),
            ("details", &metadata.details, &settings.max_details_size),
        ] {
            let size = payload.as_ref().map_or(0, size::payload);
            let what = format!("user_metadata.{what}");
            check_size(&what, "size", size, max.value(namespace))?;
        }
        Ok(())
    }

    /// `validateAndPopulateStartRequest`.
    async fn prepare_activity(
        &self,
        request: &mut StartActivityExecutionRequest,
    ) -> Result<(), ServiceError> {
        if request.request_id.is_empty() {
            request.request_id = Uuid::new_v4().to_string();
        }
        let namespace = request.namespace.clone();
        let max = self.limits.max_id_length.get();
        if let Some(context) = &request.propagated_nexus_serialization_context {
            for (name, value) in [
                ("endpoint", &context.endpoint),
                ("service", &context.service),
                ("operation", &context.operation),
            ] {
                let what = format!("Nexus serialization context {name}");
                check_length(&what, value, max)?;
            }
        }
        check_duration("StartDelay", request.start_delay.as_mut())?;
        let delayed = is_set(request.start_delay.as_ref());
        if delayed && !self.activities.start_delay.value(&namespace) {
            return Err(invalid("start_delay is not enabled for this namespace"));
        }
        if delayed || !self.activities.eager_start.value(&namespace) {
            request.request_eager_execution = false;
        }

        let mut options = ActivityOptions {
            task_queue: request.task_queue.take(),
            schedule_to_close_timeout: request.schedule_to_close_timeout,
            schedule_to_start_timeout: request.schedule_to_start_timeout,
            start_to_close_timeout: request.start_to_close_timeout,
            heartbeat_timeout: request.heartbeat_timeout,
            retry_policy: Some(request.retry_policy.take().unwrap_or_default()),
            ..Default::default()
        };
        let activity_type = request.activity_type.as_ref();
        self.normalize_activity(
            &namespace,
            &request.activity_id,
            activity_type.map_or("", |t| &t.name),
            &mut options,
            request.priority.as_ref(),
        )?;
        request.task_queue = options.task_queue;
        request.schedule_to_close_timeout = options.schedule_to_close_timeout;
        request.schedule_to_start_timeout = options.schedule_to_start_timeout;
        request.start_to_close_timeout = options.start_to_close_timeout;
        request.heartbeat_timeout = options.heartbeat_timeout;
        request.retry_policy = options.retry_policy;

        check_length("request ID", &request.request_id, max)?;
        check_length("identity", &request.identity, max)?;
        if request.id_reuse_policy == ActivityIdReusePolicy::Unspecified as i32 {
            request.id_reuse_policy = ActivityIdReusePolicy::AllowDuplicate.into();
        }
        if request.id_conflict_policy == ActivityIdConflictPolicy::Unspecified as i32 {
            request.id_conflict_policy = ActivityIdConflictPolicy::Fail.into();
        }
        self.check_activity_input(request)?;
        self.check_user_metadata(&namespace, request.user_metadata.as_ref())?;
        if request.search_attributes.is_some() {
            // Only checked here. The request keeps the aliases, as in Go.
            self.requests
                .unaliased_search_attributes(request.search_attributes.clone(), &namespace)
                .await?;
        }
        if !request.completion_callbacks.is_empty() {
            if !self.activities.callbacks.value(&namespace) {
                return Err(invalid(
                    "completion callbacks are not enabled for this namespace",
                ));
            }
            let kinds = self.activities.callback_kinds.value(&namespace);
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
        )
    }

    pub(super) async fn start_activity_execution(
        &self,
        context: Context,
        mut request: StartActivityExecutionRequest,
    ) -> Result<StartActivityExecutionResponse, Status> {
        self.check_activities_enabled(&request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        self.prepare_activity(&mut request).await?;
        let request = activity::StartActivityExecutionRequest {
            namespace_id,
            frontend_request: Some(request),
        };
        let response = self
            .activity_service()?
            .start_activity_execution(context.call(request))
            .await?;
        Ok(response.into_inner().frontend_response.unwrap_or_default())
    }

    pub(super) async fn describe_activity_execution(
        &self,
        context: Context,
        request: DescribeActivityExecutionRequest,
    ) -> Result<DescribeActivityExecutionResponse, Status> {
        self.check_activities_enabled(&request.namespace)?;
        check_activity_id(&request.activity_id, self.limits.max_id_length.get())?;
        if !request.long_poll_token.is_empty() && request.run_id.is_empty() {
            return Err(invalid("run id is required when long poll token is provided").into());
        }
        check_run_id(&request.run_id)?;
        let request = activity::DescribeActivityExecutionRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            frontend_request: Some(request),
        };
        let response = self
            .activity_service()?
            .describe_activity_execution(context.call(request))
            .await?;
        Ok(response.into_inner().frontend_response.unwrap_or_default())
    }

    pub(super) async fn poll_activity_execution(
        &self,
        context: Context,
        request: PollActivityExecutionRequest,
    ) -> Result<PollActivityExecutionResponse, Status> {
        self.check_activities_enabled(&request.namespace)?;
        check_activity_id(&request.activity_id, self.limits.max_id_length.get())?;
        check_run_id(&request.run_id)?;
        let request = activity::PollActivityExecutionRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            frontend_request: Some(request),
        };
        let response = self
            .activity_service()?
            .poll_activity_execution(context.call(request))
            .await?;
        Ok(response.into_inner().frontend_response.unwrap_or_default())
    }

    pub(super) async fn pause_activity_execution(
        &self,
        context: Context,
        mut request: PauseActivityExecutionRequest,
    ) -> Result<PauseActivityExecutionResponse, Status> {
        self.check_commands_enabled(&request.namespace, &request.workflow_id)?;
        check_command(
            &mut request.request_id,
            &request.activity_id,
            &request.identity,
            &request.run_id,
            self.limits.max_id_length.get(),
        )?;
        if len(request.reason.len()) > self.limits.blob_size_error.value(&request.namespace) {
            return Err(invalid("reason exceeds length limit").into());
        }
        let request = activity::PauseActivityExecutionRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            frontend_request: Some(request),
        };
        self.activity_service()?
            .pause_activity_execution(context.call(request))
            .await?;
        Ok(PauseActivityExecutionResponse::default())
    }

    pub(super) async fn unpause_activity_execution(
        &self,
        context: Context,
        mut request: UnpauseActivityExecutionRequest,
    ) -> Result<UnpauseActivityExecutionResponse, Status> {
        self.check_commands_enabled(&request.namespace, &request.workflow_id)?;
        check_command(
            &mut request.request_id,
            &request.activity_id,
            &request.identity,
            &request.run_id,
            self.limits.max_id_length.get(),
        )?;
        check_duration("jitter", request.jitter.as_mut())?;
        let request = activity::UnpauseActivityExecutionRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            frontend_request: Some(request),
        };
        self.activity_service()?
            .unpause_activity_execution(context.call(request))
            .await?;
        Ok(UnpauseActivityExecutionResponse::default())
    }

    pub(super) async fn reset_activity_execution(
        &self,
        context: Context,
        mut request: ResetActivityExecutionRequest,
    ) -> Result<ResetActivityExecutionResponse, Status> {
        self.check_commands_enabled(&request.namespace, &request.workflow_id)?;
        check_command(
            &mut request.request_id,
            &request.activity_id,
            &request.identity,
            &request.run_id,
            self.limits.max_id_length.get(),
        )?;
        check_duration("jitter", request.jitter.as_mut())?;
        let request = activity::ResetActivityExecutionRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            frontend_request: Some(request),
        };
        self.activity_service()?
            .reset_activity_execution(context.call(request))
            .await?;
        Ok(ResetActivityExecutionResponse::default())
    }

    /// Checks the options that the mask names. The others are not used.
    fn check_options_update(
        &self,
        request: &mut UpdateActivityExecutionOptionsRequest,
    ) -> Result<(), ServiceError> {
        let has_paths = |r: &UpdateActivityExecutionOptionsRequest| {
            r.update_mask.as_ref().is_some_and(|m| !m.paths.is_empty())
        };
        if request.restore_original {
            if has_paths(request) {
                return Err(invalid("Both UpdateMask and RestoreOriginal are provided"));
            }
            return Ok(());
        }
        let Some(options) = &mut request.activity_options else {
            return Err(invalid("ActivityOptions are not provided"));
        };
        let Some(mask) = &request.update_mask else {
            return Err(invalid("UpdateMask is not provided"));
        };
        if mask.paths.is_empty() {
            return Err(invalid("UpdateMask must specify at least one path"));
        }
        let mut paths = HashSet::new();
        for path in &mask.paths {
            let camel = field_mask::to_camel_case(path);
            if !UPDATE_PATHS.contains(&camel.as_str()) {
                return Err(invalid(format!("unsupported update_mask path: {path:?}")));
            }
            paths.insert(camel);
        }
        let updates = |path: &str| paths.contains(path);

        if updates("taskQueue.name") {
            let max = self.limits.max_id_length.get();
            tqid::normalize_and_validate_user_defined(options.task_queue.as_mut(), "", "", max)?;
        }
        for (path, what, timeout) in [
            (
                "scheduleToCloseTimeout",
                "ScheduleToCloseTimeout",
                &mut options.schedule_to_close_timeout,
            ),
            (
                "scheduleToStartTimeout",
                "ScheduleToStartTimeout",
                &mut options.schedule_to_start_timeout,
            ),
            (
                "startToCloseTimeout",
                "StartToCloseTimeout",
                &mut options.start_to_close_timeout,
            ),
            (
                "heartbeatTimeout",
                "HeartbeatTimeout",
                &mut options.heartbeat_timeout,
            ),
        ] {
            if updates(path) {
                check_duration(what, timeout.as_mut())?;
            }
        }

        let priority = options.priority.clone().unwrap_or_default();
        if updates("priority") {
            priorities::validate(Some(&priority))?;
        }
        if updates("priority.priorityKey") {
            priorities::validate(Some(&Priority {
                priority_key: priority.priority_key,
                ..Default::default()
            }))?;
        }
        if updates("priority.fairnessKey") {
            priorities::validate_fairness_key(&priority.fairness_key)?;
        }
        if updates("priority.fairnessWeight") {
            priorities::validate(Some(&Priority {
                fairness_weight: priority.fairness_weight,
                ..Default::default()
            }))?;
        }

        if updates("retryPolicy") {
            let policy = options.retry_policy.get_or_insert_default();
            self.ensure_activity_retry_policy(&request.namespace, policy)?;
        }
        let mut policy = options.retry_policy.as_mut();
        if updates("retryPolicy.initialInterval") {
            let interval = policy.as_mut().and_then(|p| p.initial_interval.as_mut());
            check_duration("InitialInterval set on retry policy", interval)?;
        }
        if updates("retryPolicy.backoffCoefficient")
            && policy.as_ref().map_or(0.0, |p| p.backoff_coefficient) < 1.0
        {
            return Err(invalid(
                "BackoffCoefficient cannot be less than 1 on retry policy.",
            ));
        }
        if updates("retryPolicy.maximumInterval") {
            let interval = policy.as_mut().and_then(|p| p.maximum_interval.as_mut());
            check_duration("MaximumInterval set on retry policy", interval)?;
        }
        if updates("retryPolicy.maximumAttempts")
            && policy.as_ref().map_or(0, |p| p.maximum_attempts) < 0
        {
            return Err(invalid(
                "MaximumAttempts cannot be negative on retry policy.",
            ));
        }
        Ok(())
    }

    pub(super) async fn update_activity_execution_options(
        &self,
        context: Context,
        mut request: UpdateActivityExecutionOptionsRequest,
    ) -> Result<UpdateActivityExecutionOptionsResponse, Status> {
        self.check_commands_enabled(&request.namespace, &request.workflow_id)?;
        check_command(
            &mut request.request_id,
            &request.activity_id,
            &request.identity,
            &request.run_id,
            self.limits.max_id_length.get(),
        )?;
        self.check_options_update(&mut request)?;
        let request = activity::UpdateActivityExecutionOptionsRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            frontend_request: Some(request),
        };
        let response = self
            .activity_service()?
            .update_activity_execution_options(context.call(request))
            .await?;
        let response = response.into_inner().frontend_response.unwrap_or_default();
        Ok(UpdateActivityExecutionOptionsResponse {
            activity_options: response.activity_options,
        })
    }
}
