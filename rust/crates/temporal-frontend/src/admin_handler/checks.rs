use super::*;
use temporal_persistence::serialization::{deserialize_stored_events, serialize_events};
use temporal_proto::temporal::server::api::{
    enums::v1::HealthState,
    health::v1::{HealthCheck, HostHealthDetail, ServiceHealthDetail},
};

impl AdminHandler {
    pub fn with_import_validator(
        mut self,
        workflow: Arc<crate::workflow_handler::WorkflowHandler>,
    ) -> Self {
        self.import_validator = Some(workflow);
        self
    }

    pub(super) async fn resend_replication_tasks(
        &self,
        _: Context,
        _: ResendReplicationTasksRequest,
    ) -> Result<ResendReplicationTasksResponse, Status> {
        Err(ServiceError::unimplemented(
            "ResendReplicationTasks is not implemented in AdminHandler",
        )
        .into())
    }

    pub(super) async fn import_workflow_execution(
        &self,
        ctx: Context,
        req: ImportWorkflowExecutionRequest,
    ) -> Result<ImportWorkflowExecutionResponse, Status> {
        validate_execution(req.execution.as_ref())?;
        let namespace_id = self.namespace_id(&req.namespace).await?;
        let mut batches = req.history_batches;
        for batch in &mut batches {
            let mut events = temporal_persistence::DataBlob::try_from(batch.clone())
                .and_then(|blob| deserialize_stored_events(&blob))
                .map_err(|e| ServiceError::invalid_argument(e.to_string()))?;
            let mut changed = false;
            for event in &mut events {
                let Some(field) = temporal_searchattribute::event_field_mut(event) else {
                    continue;
                };
                if let Some(attributes) = field.take() {
                    let workflow = self.import_validator.as_ref().ok_or_else(|| {
                        Status::unavailable("search attribute validator unavailable")
                    })?;
                    *field = workflow
                        .requests
                        .import_attributes(attributes, &req.namespace)
                        .await?;
                    changed = true;
                }
            }
            if changed {
                *batch = serialize_events(&events)
                    .map_err(|e| ServiceError::invalid_argument(e.to_string()))?
                    .into();
            }
        }
        let response = self
            .parts
            .history
            .import_workflow_execution(ctx.call(history::ImportWorkflowExecutionRequest {
                namespace_id,
                execution: req.execution,
                history_batches: batches,
                version_history: req.version_history,
                token: req.token,
            }))
            .await?
            .into_inner();
        Ok(ImportWorkflowExecutionResponse {
            token: response.token,
        })
    }

    pub(super) async fn deep_health_check(
        &self,
        ctx: Context,
        _: DeepHealthCheckRequest,
    ) -> Result<DeepHealthCheckResponse, Status> {
        let down = HealthState::NotServing as i32;
        let up = HealthState::Serving as i32;
        let calls = self
            .parts
            .hosts
            .available_history()?
            .into_iter()
            .map(|address| {
                let request = ctx.call(history::DeepHealthCheckRequest {
                    host_address: address.clone(),
                });
                async move {
                    match self.parts.history.deep_health_check(request).await {
                        Ok(resp) => {
                            let r = resp.into_inner();
                            HostHealthDetail {
                                address,
                                state: r.state,
                                checks: r.checks,
                                unenforced_state: r.unenforced_state,
                            }
                        }
                        Err(err) => HostHealthDetail {
                            address,
                            state: down,
                            unenforced_state: down,
                            checks: vec![HealthCheck {
                                check_type: "host_availability".into(),
                                state: down,
                                enforced: true,
                                message: format!(
                                    "failed to reach host for health check: {}",
                                    err.message()
                                ),
                                ..Default::default()
                            }],
                        },
                    }
                }
            });
        let hosts = futures_util::future::join_all(calls).await;
        let threshold = self.health_threshold.get();
        let aggregate = |include_unenforced: bool| {
            let failed = hosts
                .iter()
                .filter(|h| h.state != up || (include_unenforced && h.unenforced_state != up))
                .count();
            if hosts.is_empty() || failed as f64 / hosts.len() as f64 >= threshold {
                down
            } else {
                up
            }
        };
        let state = aggregate(false);
        let unenforced_state = aggregate(true);
        let message = if hosts.is_empty() {
            "no available hosts in membership"
        } else {
            ""
        };
        Ok(DeepHealthCheckResponse {
            state,
            unenforced_state,
            services: vec![ServiceHealthDetail {
                service: "history".into(),
                state,
                unenforced_state,
                hosts,
                message: message.into(),
            }],
        })
    }
}
