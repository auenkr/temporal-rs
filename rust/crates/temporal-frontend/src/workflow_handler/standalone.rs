//! Standalone batch targets use CHASM visibility and the owning History shard.
use super::{ActivityService, Context, NexusOperationService, WorkflowHandler};
use crate::errors;
use prost::Message;
use std::sync::Arc;
use temporal_common::{enums::GoEnum, error::ServiceError, farm, go, payload, timestamp};
use temporal_proto::temporal::{
    api::{
        activity::v1::ActivityExecutionListInfo,
        common::v1::ActivityType,
        enums::v1::{
            ActivityExecutionStatus, NexusOperationExecutionStatus, NexusOperationWaitStage,
        },
        nexus::v1::NexusOperationExecutionListInfo,
        workflowservice::v1::*,
    },
    server::{
        api::{
            chasm::v1::VisibilityExecutionInfo,
            persistence::v1::ChasmComponentRef,
            visibilityservice::v1::{CountChasmExecutionsRequest, ListChasmExecutionsRequest},
        },
        chasm::lib::{activity::proto::v1 as activity, nexusoperation::proto::v1 as nexus},
    },
};
use tonic::Status;
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Kind {
    Activity,
    Nexus,
}

impl Kind {
    fn archetype(self) -> u32 {
        farm::fingerprint32(match self {
            Self::Activity => b"activity.activity",
            Self::Nexus => b"nexusoperation.operation",
        })
    }

    pub(super) fn validate(
        self,
        id: &str,
        run: &str,
        mutation: Option<(&mut String, &str, &str)>,
        limit: i64,
        reason_limit: i64,
    ) -> Result<(), ServiceError> {
        let activity = self == Self::Activity;
        let check = |field: &str, value: &str, max: i64| {
            if i64::try_from(value.len()).unwrap_or(i64::MAX) > max {
                return Err(ServiceError::invalid_argument(format!(
                    "{field} exceeds length limit. Length={} Limit={max}",
                    value.len()
                )));
            }
            Ok(())
        };
        let request_id = |request: &mut String| {
            if request.is_empty() {
                *request = Uuid::new_v4().to_string();
                if !activity {
                    return Ok(());
                }
            }
            check(
                if activity { "request ID" } else { "request_id" },
                request,
                limit,
            )
        };
        let mut fields = mutation;
        if !activity && let Some((request, _, _)) = &mut fields {
            request_id(request)?;
        }
        let label = if activity {
            "activity ID"
        } else {
            "operation_id"
        };
        if id.is_empty() {
            return Err(ServiceError::invalid_argument(format!(
                "{label} is required"
            )));
        }
        check(label, id, limit)?;
        if activity && let Some((request, identity, _)) = &mut fields {
            request_id(request)?;
            check("identity", identity, limit)?;
        }
        if !run.is_empty() && Uuid::parse_str(run).is_err() {
            return Err(ServiceError::invalid_argument(if activity {
                "invalid run id: must be a valid UUID"
            } else {
                "run_id is not a valid UUID"
            }));
        }
        if let Some((_, identity, reason)) = fields {
            if activity {
                if i64::try_from(reason.len()).unwrap_or(i64::MAX) > reason_limit {
                    return Err(ServiceError::invalid_argument(
                        "reason exceeds length limit",
                    ));
                }
            } else {
                check("identity", identity, limit)?;
                check("reason", reason, reason_limit)?;
            }
        }
        Ok(())
    }
}

fn value(info: &VisibilityExecutionInfo, key: &str) -> String {
    info.chasm_search_attributes
        .as_ref()
        .and_then(|a| a.indexed_fields.get(key))
        .and_then(|p| payload::decode(p).ok())
        .unwrap_or_default()
}

fn times(
    info: &VisibilityExecutionInfo,
) -> (
    Option<prost_types::Timestamp>,
    Option<prost_types::Duration>,
) {
    let nonzero = |t: &prost_types::Timestamp| t.seconds != -62135596800 || t.nanos != 0;
    let close = info.close_time.filter(nonzero);
    let duration = close
        .zip(info.start_time.filter(nonzero))
        .map(|(end, start)| {
            let delta = timestamp::from_proto_timestamp(Some(&end))
                - timestamp::from_proto_timestamp(Some(&start));
            // Go's Time.Sub preserves clock skew and saturates at signed nanoseconds.
            let bound = if delta.num_seconds() < 0 {
                i64::MIN
            } else {
                i64::MAX
            };
            timestamp::to_proto_duration(go::Duration(delta.num_nanoseconds().unwrap_or(bound)))
        });
    (close, duration)
}

fn activity_info(info: VisibilityExecutionInfo) -> ActivityExecutionListInfo {
    let (close_time, execution_duration) = times(&info);
    let execution_time = chrono::DateTime::parse_from_rfc3339(&value(&info, "ExecutionTime"))
        .ok()
        .map(|t| timestamp::to_proto_timestamp(t.to_utc()));
    ActivityExecutionListInfo {
        activity_type: Some(ActivityType {
            name: value(&info, "ActivityType"),
        }),
        status: ActivityExecutionStatus::parse_go_name(&value(&info, "ExecutionStatus"))
            .unwrap_or_default()
            .into(),
        task_queue: value(&info, "TaskQueue"),
        activity_id: info.business_id,
        run_id: info.run_id,
        schedule_time: info.start_time,
        close_time,
        execution_duration,
        execution_time,
        state_transition_count: info.state_transition_count,
        state_size_bytes: info.history_size_bytes,
        search_attributes: Some(info.custom_search_attributes.unwrap_or_default()),
    }
}

fn nexus_info(info: VisibilityExecutionInfo) -> NexusOperationExecutionListInfo {
    let (close_time, execution_duration) = times(&info);
    NexusOperationExecutionListInfo {
        endpoint: value(&info, "Endpoint"),
        service: value(&info, "Service"),
        operation: value(&info, "Operation"),
        status: NexusOperationExecutionStatus::parse_go_name(&value(&info, "ExecutionStatus"))
            .unwrap_or_default()
            .into(),
        operation_id: info.business_id,
        run_id: info.run_id,
        schedule_time: info.start_time,
        close_time,
        execution_duration,
        state_transition_count: info.state_transition_count,
        search_attributes: Some(info.custom_search_attributes.unwrap_or_default()),
        // Go currently leaves this field unset for standalone Nexus operations.
        state_size_bytes: 0,
    }
}

/// Tokens are references to a component of an execution (`DeserializeComponentRef`).
fn check_poll_token(token: &[u8], namespace_id: &str) -> Result<(), ServiceError> {
    let reference = ChasmComponentRef::decode(token)
        .ok()
        .filter(|r| !r.business_id.is_empty() && !r.namespace_id.is_empty())
        .ok_or_else(|| ServiceError::invalid_argument("invalid long poll token"))?;
    if reference.namespace_id != namespace_id {
        return Err(ServiceError::invalid_argument(
            "long poll token does not match execution",
        ));
    }
    Ok(())
}

impl WorkflowHandler {
    pub fn with_standalone(
        mut self,
        activity: Arc<dyn ActivityService>,
        nexus: Arc<dyn NexusOperationService>,
    ) -> Self {
        self.activity_client = Some(activity);
        self.nexus_client = Some(nexus);
        self
    }

    pub(super) fn check_standalone(&self, kind: Kind, ns: &str) -> Result<(), ServiceError> {
        match kind {
            Kind::Activity if !self.limits.standalone_activities.value(ns) => {
                Err(errors::standalone_activities_disabled())
            }
            Kind::Nexus
                if !self.limits.chasm.value(ns) || !self.limits.standalone_nexus.value(ns) =>
            {
                Err(ServiceError::unimplemented(
                    "Standalone Nexus operation is disabled",
                ))
            }
            _ => Ok(()),
        }
    }

    pub(super) async fn list_activity_executions(
        &self,
        _: Context,
        request: ListActivityExecutionsRequest,
    ) -> Result<ListActivityExecutionsResponse, Status> {
        let kind = Kind::Activity;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let page_size = self
            .visibility
            .page_size(&request.namespace, request.page_size);
        let result = self
            .stores
            .visibility
            .list_chasm_executions(&ListChasmExecutionsRequest {
                archetype_id: kind.archetype(),
                namespace_id,
                namespace: request.namespace,
                query: request.query,
                page_size,
                next_page_token: request.next_page_token,
            })
            .await
            .map_err(ServiceError::from)?;
        Ok(ListActivityExecutionsResponse {
            executions: result.executions.into_iter().map(activity_info).collect(),
            next_page_token: result.next_page_token,
        })
    }

    pub(super) async fn list_nexus_operation_executions(
        &self,
        _: Context,
        request: ListNexusOperationExecutionsRequest,
    ) -> Result<ListNexusOperationExecutionsResponse, Status> {
        let kind = Kind::Nexus;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let page_size = self
            .visibility
            .page_size(&request.namespace, request.page_size);
        let result = self
            .stores
            .visibility
            .list_chasm_executions(&ListChasmExecutionsRequest {
                archetype_id: kind.archetype(),
                namespace_id,
                namespace: request.namespace,
                query: request.query,
                page_size,
                next_page_token: request.next_page_token,
            })
            .await
            .map_err(ServiceError::from)?;
        Ok(ListNexusOperationExecutionsResponse {
            operations: result.executions.into_iter().map(nexus_info).collect(),
            next_page_token: result.next_page_token,
        })
    }

    pub(super) async fn count_activity_executions(
        &self,
        _: Context,
        request: CountActivityExecutionsRequest,
    ) -> Result<CountActivityExecutionsResponse, Status> {
        let kind = Kind::Activity;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let result = self
            .stores
            .visibility
            .count_chasm_executions(&CountChasmExecutionsRequest {
                archetype_id: kind.archetype(),
                namespace_id,
                namespace: request.namespace,
                query: request.query,
            })
            .await
            .map_err(ServiceError::from)?;
        Ok(CountActivityExecutionsResponse {
            count: result.count,
            groups: result
                .groups
                .into_iter()
                .map(|g| count_activity_executions_response::AggregationGroup {
                    group_values: g.group_values,
                    count: g.count,
                })
                .collect(),
        })
    }

    pub(super) async fn count_nexus_operation_executions(
        &self,
        _: Context,
        request: CountNexusOperationExecutionsRequest,
    ) -> Result<CountNexusOperationExecutionsResponse, Status> {
        let kind = Kind::Nexus;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let result = self
            .stores
            .visibility
            .count_chasm_executions(&CountChasmExecutionsRequest {
                archetype_id: kind.archetype(),
                namespace_id,
                namespace: request.namespace,
                query: request.query,
            })
            .await
            .map_err(ServiceError::from)?;
        Ok(CountNexusOperationExecutionsResponse {
            count: result.count,
            groups: result
                .groups
                .into_iter()
                .map(
                    |g| count_nexus_operation_executions_response::AggregationGroup {
                        group_values: g.group_values,
                        count: g.count,
                    },
                )
                .collect(),
        })
    }

    pub(super) async fn request_cancel_activity_execution(
        &self,
        context: Context,
        mut request: RequestCancelActivityExecutionRequest,
    ) -> Result<RequestCancelActivityExecutionResponse, Status> {
        let kind = Kind::Activity;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        kind.validate(
            &request.activity_id,
            &request.run_id,
            Some((&mut request.request_id, &request.identity, &request.reason)),
            self.limits.max_id_length.get(),
            self.limits.blob_size_error.value(&request.namespace),
        )?;

        let client = self
            .activity_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone activity client unavailable"))?;
        client
            .request_cancel_activity_execution(context.call(
                activity::RequestCancelActivityExecutionRequest {
                    namespace_id,
                    frontend_request: Some(request),
                },
            ))
            .await?;
        Ok(RequestCancelActivityExecutionResponse::default())
    }

    pub(super) async fn request_cancel_nexus_operation_execution(
        &self,
        context: Context,
        mut request: RequestCancelNexusOperationExecutionRequest,
    ) -> Result<RequestCancelNexusOperationExecutionResponse, Status> {
        let kind = Kind::Nexus;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        kind.validate(
            &request.operation_id,
            &request.run_id,
            Some((&mut request.request_id, &request.identity, &request.reason)),
            self.limits.max_id_length.get(),
            self.limits.nexus_reason.value(&request.namespace),
        )?;

        let client = self
            .nexus_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone nexus client unavailable"))?;
        client
            .request_cancel_nexus_operation(context.call(
                nexus::RequestCancelNexusOperationRequest {
                    namespace_id,
                    frontend_request: Some(request),
                },
            ))
            .await?;
        Ok(RequestCancelNexusOperationExecutionResponse::default())
    }

    pub(super) async fn terminate_activity_execution(
        &self,
        context: Context,
        mut request: TerminateActivityExecutionRequest,
    ) -> Result<TerminateActivityExecutionResponse, Status> {
        let kind = Kind::Activity;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        kind.validate(
            &request.activity_id,
            &request.run_id,
            Some((&mut request.request_id, &request.identity, &request.reason)),
            self.limits.max_id_length.get(),
            self.limits.blob_size_error.value(&request.namespace),
        )?;

        let client = self
            .activity_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone activity client unavailable"))?;
        client
            .terminate_activity_execution(context.call(
                activity::TerminateActivityExecutionRequest {
                    namespace_id,
                    frontend_request: Some(request),
                },
            ))
            .await?;
        Ok(TerminateActivityExecutionResponse::default())
    }

    pub(super) async fn terminate_nexus_operation_execution(
        &self,
        context: Context,
        mut request: TerminateNexusOperationExecutionRequest,
    ) -> Result<TerminateNexusOperationExecutionResponse, Status> {
        let kind = Kind::Nexus;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        kind.validate(
            &request.operation_id,
            &request.run_id,
            Some((&mut request.request_id, &request.identity, &request.reason)),
            self.limits.max_id_length.get(),
            self.limits.nexus_reason.value(&request.namespace),
        )?;

        let client = self
            .nexus_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone nexus client unavailable"))?;
        client
            .terminate_nexus_operation(context.call(nexus::TerminateNexusOperationRequest {
                namespace_id,
                frontend_request: Some(request),
            }))
            .await?;
        Ok(TerminateNexusOperationExecutionResponse::default())
    }

    pub(super) async fn describe_nexus_operation_execution(
        &self,
        context: Context,
        request: DescribeNexusOperationExecutionRequest,
    ) -> Result<DescribeNexusOperationExecutionResponse, Status> {
        let kind = Kind::Nexus;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let max = self.limits.max_id_length.get();
        // The ID comes before the token, and the token before the run.
        kind.validate(&request.operation_id, "", None, max, 0)?;
        let token = &request.long_poll_token;
        if !token.is_empty() && request.run_id.is_empty() {
            return Err(ServiceError::invalid_argument(
                "run_id is required when long_poll_token is provided",
            )
            .into());
        }
        kind.validate(&request.operation_id, &request.run_id, None, max, 0)?;
        if !token.is_empty() {
            check_poll_token(token, &namespace_id)?;
        }
        let client = self
            .nexus_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone nexus client unavailable"))?;
        let response = client
            .describe_nexus_operation(context.call(nexus::DescribeNexusOperationRequest {
                namespace_id,
                frontend_request: Some(request),
            }))
            .await?;
        Ok(response.into_inner().frontend_response.unwrap_or_default())
    }

    pub(super) async fn poll_nexus_operation_execution(
        &self,
        context: Context,
        mut request: PollNexusOperationExecutionRequest,
    ) -> Result<PollNexusOperationExecutionResponse, Status> {
        let kind = Kind::Nexus;
        self.check_standalone(kind, &request.namespace)?;
        match NexusOperationWaitStage::try_from(request.wait_stage) {
            Ok(NexusOperationWaitStage::Unspecified) => {
                request.wait_stage = NexusOperationWaitStage::Closed.into();
            }
            Ok(NexusOperationWaitStage::Started | NexusOperationWaitStage::Closed) => {}
            _ => {
                let stage = NexusOperationWaitStage::go_name_of(request.wait_stage);
                let message = format!("unsupported wait_stage: {stage}");
                return Err(ServiceError::invalid_argument(message).into());
            }
        }
        let max = self.limits.max_id_length.get();
        kind.validate(&request.operation_id, &request.run_id, None, max, 0)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let client = self
            .nexus_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone nexus client unavailable"))?;
        let response = client
            .poll_nexus_operation(context.call(nexus::PollNexusOperationRequest {
                namespace_id,
                frontend_request: Some(request),
            }))
            .await?;
        Ok(response.into_inner().frontend_response.unwrap_or_default())
    }

    pub(super) async fn delete_activity_execution(
        &self,
        context: Context,
        request: DeleteActivityExecutionRequest,
    ) -> Result<DeleteActivityExecutionResponse, Status> {
        let kind = Kind::Activity;
        self.check_standalone(kind, &request.namespace)?;

        kind.validate(
            &request.activity_id,
            &request.run_id,
            None,
            self.limits.max_id_length.get(),
            self.limits.blob_size_error.value(&request.namespace),
        )?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let client = self
            .activity_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone activity client unavailable"))?;
        client
            .delete_activity_execution(context.call(activity::DeleteActivityExecutionRequest {
                namespace_id,
                frontend_request: Some(request),
            }))
            .await?;
        Ok(DeleteActivityExecutionResponse::default())
    }

    pub(super) async fn delete_nexus_operation_execution(
        &self,
        context: Context,
        request: DeleteNexusOperationExecutionRequest,
    ) -> Result<DeleteNexusOperationExecutionResponse, Status> {
        let kind = Kind::Nexus;
        self.check_standalone(kind, &request.namespace)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        kind.validate(
            &request.operation_id,
            &request.run_id,
            None,
            self.limits.max_id_length.get(),
            self.limits.nexus_reason.value(&request.namespace),
        )?;

        let client = self
            .nexus_client
            .as_ref()
            .ok_or_else(|| Status::unimplemented("standalone nexus client unavailable"))?;
        client
            .delete_nexus_operation(context.call(nexus::DeleteNexusOperationRequest {
                namespace_id,
                frontend_request: Some(request),
            }))
            .await?;
        Ok(DeleteNexusOperationExecutionResponse::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_visibility_duration() {
        let at = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        let mut info = VisibilityExecutionInfo {
            start_time: at(10),
            ..Default::default()
        };
        assert_eq!(times(&info).1, None);
        for (end, nanos) in [
            (9, -1_000_000_000),
            (10, 0),
            (11, 1_000_000_000),
            (-10_000_000_000, i64::MIN),
            (10_000_000_000, i64::MAX),
        ] {
            info.close_time = at(end);
            let want = timestamp::to_proto_duration(go::Duration(nanos));
            assert_eq!(times(&info).1, Some(want));
        }
        info.start_time = at(-62_135_596_800);
        assert_eq!(times(&info).1, None);
    }

    #[test]
    fn validation_matches_standalone_go_handlers() {
        for (kind, missing, invalid) in [
            (
                Kind::Activity,
                "activity ID is required",
                "invalid run id: must be a valid UUID",
            ),
            (
                Kind::Nexus,
                "operation_id is required",
                "run_id is not a valid UUID",
            ),
        ] {
            assert_eq!(
                kind.validate("", "", None, 100, 100).unwrap_err().message(),
                missing
            );
            assert_eq!(
                kind.validate("target", "bad", None, 100, 100)
                    .unwrap_err()
                    .message(),
                invalid
            );
            let mut id = String::new();
            kind.validate("target", "", Some((&mut id, "caller", "reason")), 100, 100)
                .unwrap();
            assert!(Uuid::parse_str(&id).is_ok());
            let previous = id.clone();
            kind.validate("target", "", Some((&mut id, "caller", "reason")), 100, 100)
                .unwrap();
            assert_eq!(id, previous);
        }
    }
}
