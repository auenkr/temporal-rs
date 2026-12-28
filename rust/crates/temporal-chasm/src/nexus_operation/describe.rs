use super::*;
use crate::component_ref::ComponentRef;
use std::cmp::Ordering;
use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::api::{
    callback::v1::CallbackInfo,
    common::v1::SearchAttributes,
    nexus::v1::{NexusOperationExecutionCancellationInfo, NexusOperationExecutionInfo},
    nexusoperation::v1::{self as api, callback_info},
    workflowservice::v1::{
        DescribeNexusOperationExecutionRequest as Request,
        DescribeNexusOperationExecutionResponse as Response,
        describe_nexus_operation_execution_response::Outcome,
    },
};

/// None means the supplied reference is still current. The caller must release
/// the lease before waiting for the next transition.
pub fn describe(
    ctx: &Context<'_>,
    root: Handle<Operation>,
    request: &Request,
    transitions: i64,
    size: i64,
) -> Result<Option<Response>, ServiceError> {
    let reference = ctx.reference(root)?;
    if !request.long_poll_token.is_empty() {
        let previous = ComponentRef::deserialize(&request.long_poll_token)
            .map_err(|_| ServiceError::invalid_argument("invalid long poll token"))?;
        if previous.key != reference.key {
            return Err(ServiceError::invalid_argument(
                "long poll token does not match execution",
            ));
        }
        match crate::transition_history::compare(
            previous.execution_last_update.as_ref(),
            reference.execution_last_update.as_ref(),
        ) {
            Ordering::Equal => return Ok(None),
            Ordering::Greater => {
                return Err(ServiceError::unavailable(
                    "cached mutable state could potentially be stale",
                ));
            }
            Ordering::Less => {}
        }
    }
    let state = ctx.data(root)?;
    let data = ctx
        .data_field(root, REQUEST_DATA)?
        .ok_or_else(|| ServiceError::internal("missing Nexus request data"))?;
    let cancellation_info = if let Some(child) = ctx.component(root, CANCELLATION)? {
        let cancel = ctx.data(child)?;
        Some(NexusOperationExecutionCancellationInfo {
            requested_time: cancel.requested_time,
            state: cancellation::api_state(cancel.status()).into(),
            attempt: cancel.attempt,
            last_attempt_complete_time: cancel.last_attempt_complete_time,
            last_attempt_failure: cancel.last_attempt_failure.clone(),
            next_attempt_schedule_time: cancel.next_attempt_schedule_time,
            reason: cancel.reason.clone(),
            ..Default::default()
        })
    } else {
        None
    };
    let mut info = NexusOperationExecutionInfo {
        operation_id: reference.key.business_id.clone(),
        run_id: reference.key.run_id.clone(),
        endpoint: state.endpoint.clone(),
        service: state.service.clone(),
        operation: state.operation.clone(),
        status: execution_status(state.status()).into(),
        state: pending_state(state.status()).into(),
        schedule_to_close_timeout: state.schedule_to_close_timeout,
        schedule_to_start_timeout: state.schedule_to_start_timeout,
        start_to_close_timeout: state.start_to_close_timeout,
        attempt: state.attempt,
        schedule_time: state.scheduled_time,
        last_attempt_complete_time: state.last_attempt_complete_time,
        last_attempt_failure: state.last_attempt_failure.clone(),
        next_attempt_schedule_time: state.next_attempt_schedule_time,
        request_id: state.request_id.clone(),
        operation_token: state.operation_token.clone(),
        state_transition_count: transitions,
        state_size_bytes: size,
        search_attributes: Some(SearchAttributes {
            indexed_fields: ctx
                .component(root, VISIBILITY)?
                .map(|v| visibility::search_attributes(ctx, v))
                .transpose()?
                .unwrap_or_default(),
        }),
        nexus_header: data.nexus_header.clone(),
        user_metadata: data.user_metadata.clone(),
        identity: data.identity.clone(),
        links: state.links.clone(),
        cancellation_info,
        ..Default::default()
    };
    if let Some(scheduled) = state.scheduled_time.as_ref() {
        let start = from_proto_timestamp(Some(scheduled));
        info.expiration_time = state.schedule_to_close_timeout.as_ref().map(|timeout| {
            to_proto_timestamp(transition::add(start, from_proto_duration(Some(timeout))))
        });
        info.close_time = state.closed_time;
        let end = info
            .close_time
            .as_ref()
            .map(|t| from_proto_timestamp(Some(t)))
            .unwrap_or_else(|| ctx.now());
        info.execution_duration = Some(to_proto_duration(Duration(
            (end - start).num_nanoseconds().unwrap_or(i64::MAX),
        )));
    }
    let mut response = Response {
        run_id: reference.key.run_id.clone(),
        info: Some(info),
        long_poll_token: reference.serialize().into(),
        ..Default::default()
    };
    if request.include_input {
        response.input = data.input.clone();
    }
    if request.include_outcome {
        response.outcome = outcome(ctx, root)?.map(|value| match value {
            poll::Outcome::Result(result) => Outcome::Result(result),
            poll::Outcome::Failure(failure) => Outcome::Failure(failure),
        });
    }
    for key in ctx.keys(root, CALLBACKS)? {
        let child = ctx
            .item(root, CALLBACKS, &key)?
            .ok_or_else(|| ServiceError::internal("missing Nexus callback"))?;
        let cb = ctx.data(child)?;
        let (status, reason) = callback::api_state(cb, |_| false)?;
        response.completion_callbacks.push(api::CallbackInfo {
            trigger: Some(callback_info::Trigger {
                variant: Some(callback_info::trigger::Variant::OperationCompleted(
                    callback_info::OperationCompleted {},
                )),
            }),
            info: Some(CallbackInfo {
                callback: cb.callback.as_ref().map(callback::to_api).transpose()?,
                registration_time: cb.registration_time,
                state: status.into(),
                blocked_reason: reason.into(),
                request_id: cb.request_id.clone(),
                attempt: cb.attempt,
                last_attempt_complete_time: cb.last_attempt_complete_time,
                last_attempt_failure: cb.last_attempt_failure.clone(),
                next_attempt_schedule_time: cb.next_attempt_schedule_time,
            }),
        });
    }
    Ok(Some(response))
}
