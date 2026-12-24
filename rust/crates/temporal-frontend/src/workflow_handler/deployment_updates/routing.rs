//! Current and ramping version updates use the same deployment workflow.
use super::*;
use temporal_proto::temporal::api::{enums::v1::WorkflowExecutionStatus, failure::v1::Failure};

pub(super) struct Change {
    version: String,
    percentage: Option<f32>,
}

impl Change {
    pub(super) fn from_update(request: &update::Request) -> Result<Option<Self>, ServiceError> {
        let Some(input) = request.input.as_ref() else {
            return Ok(None);
        };
        let payload = value::first(input.args.as_ref());
        let decode_error = |e: value::DecodeError| ServiceError::internal(e.to_string());
        Ok(match input.name.as_str() {
            "set-current-version" => {
                let args: deployment::SetCurrentVersionArgs =
                    value::to_message(payload).map_err(decode_error)?;
                Some(Self {
                    version: args.version,
                    percentage: None,
                })
            }
            "set-ramping-version" => {
                let args: deployment::SetRampingVersionArgs =
                    value::to_message(payload).map_err(decode_error)?;
                Some(Self {
                    version: args.version,
                    percentage: Some(args.percentage),
                })
            }
            _ => None,
        })
    }

    pub(super) fn failure(&self, failure: &Failure) -> Option<Result<Payloads, ServiceError>> {
        let FailureInfo::ApplicationFailureInfo(info) = failure.failure_info.as_ref()? else {
            return None;
        };
        if info.r#type == "Version not found in deployment" {
            let v = version::external_from_string_v31(&self.version).unwrap_or_default();
            return Some(Err(ServiceError::not_found(format!(
                "build ID '{}' not found in Worker Deployment '{}'",
                v.build_id, v.deployment_name
            ))));
        }
        if info.r#type != "errNoChange" {
            return None;
        }
        let conflict_token = value::first(info.details.as_ref())
            .map(|p| p.data.clone())
            .unwrap_or_default();
        let previous_version = self.version.clone();
        let payload = match self.percentage {
            Some(previous_percentage) => value::message(&deployment::SetRampingVersionResponse {
                previous_version,
                previous_percentage,
                conflict_token,
            }),
            None => value::message(&deployment::SetCurrentVersionResponse {
                previous_version,
                conflict_token,
            }),
        };
        Some(Ok(value::single(payload)))
    }
}

struct Route {
    namespace: String,
    id: String,
    name: String,
    allow_no_pollers: bool,
}

impl WorkflowHandler {
    async fn apply_route(
        &self,
        context: Context,
        route: Route,
        raw: &str,
        update: update::Request,
    ) -> Result<Payloads, Status> {
        let Route {
            namespace,
            id,
            name,
            allow_no_pollers,
        } = route;
        let parsed = if raw.is_empty() {
            None
        } else {
            version::from_string_v31(raw).map_err(|e| {
                ServiceError::invalid_argument(format!("invalid version string: {e}"))
            })?
        };
        if parsed.as_ref().is_some_and(|v| v.deployment_name != name) {
            return Err(ServiceError::invalid_argument(format!(
                "invalid version string '{raw}' does not match deployment name '{name}'"
            ))
            .into());
        }
        let max = self.limits.max_id_length.get();
        version::validate_field(version::DEPLOYMENT_NAME_FIELD, &name, max)?;
        let workflow = format!("{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{name}");
        if !allow_no_pollers {
            return self.deployment_update(context, namespace, id, workflow, update, None).await.map_err(|error| {
                if matches!(error.kind(), ErrorKind::NotFound(_)) && !error.message().starts_with("build ID '") {
                    ServiceError::not_found(format!("no Worker Deployment found with name '{name}'; does your Worker Deployment have pollers?")).into()
                } else { error.into() }
            });
        }
        if let Some(v) = parsed {
            version::validate_field(version::BUILD_ID_FIELD, &v.build_id, max)?;
        }
        let describe = history::DescribeWorkflowExecutionRequest {
            namespace_id: id.clone(),
            request: Some(DescribeWorkflowExecutionRequest {
                namespace: namespace.clone(),
                execution: Some(WorkflowExecution {
                    workflow_id: workflow,
                    ..Default::default()
                }),
            }),
        };
        let running = match self
            .history
            .describe_workflow_execution(context.call(describe))
            .await
        {
            Ok(r) => r
                .into_inner()
                .workflow_execution_info
                .is_some_and(|info| info.status() == WorkflowExecutionStatus::Running),
            Err(error) if crate::errors::is_not_found(&error) => false,
            Err(error) => return Err(error),
        };
        if !running {
            self.check_deployment_count(context.clone(), &namespace)
                .await?;
        }
        self.start_deployment_update(
            context,
            namespace,
            id,
            name,
            uuid::Uuid::new_v4().to_string(),
            update,
        )
        .await
    }

    #[allow(deprecated)]
    pub(crate) async fn set_worker_deployment_current_version(
        &self,
        context: Context,
        request: SetWorkerDeploymentCurrentVersionRequest,
    ) -> Result<SetWorkerDeploymentCurrentVersionResponse, Status> {
        self.check_deployments(&request.namespace)?;
        let id = self.namespace_id(&request.namespace).await?;
        if request.deployment_name.is_empty() {
            return Err(ServiceError::invalid_argument("deployment name cannot be empty").into());
        }
        let mut raw = request.version;
        if raw.is_empty() {
            raw = if request.build_id.is_empty() {
                version::UNVERSIONED.into()
            } else {
                format!("{}.{}", request.deployment_name, request.build_id)
            };
        }
        let args = deployment::SetCurrentVersionArgs {
            identity: request.identity.clone(),
            version: raw,
            ignore_missing_task_queues: request.ignore_missing_task_queues,
            conflict_token: request.conflict_token,
            allow_no_pollers: request.allow_no_pollers,
        };
        let route = Route {
            namespace: request.namespace,
            id,
            name: request.deployment_name,
            allow_no_pollers: request.allow_no_pollers,
        };
        let result = self
            .apply_route(
                context,
                route,
                &args.version,
                input("set-current-version", &args, request.identity),
            )
            .await?;
        let response: deployment::SetCurrentVersionResponse =
            value::to_message(value::first(Some(&result)))
                .map_err(|e| Status::unknown(e.to_string()))?;
        Ok(SetWorkerDeploymentCurrentVersionResponse {
            previous_deployment_version: version::external_from_string_v31(
                &response.previous_version,
            ),
            previous_version: response.previous_version,
            conflict_token: response.conflict_token,
        })
    }

    #[allow(deprecated)]
    pub(crate) async fn set_worker_deployment_ramping_version(
        &self,
        context: Context,
        request: SetWorkerDeploymentRampingVersionRequest,
    ) -> Result<SetWorkerDeploymentRampingVersionResponse, Status> {
        self.check_deployments(&request.namespace)?;
        let id = self.namespace_id(&request.namespace).await?;
        let mut raw = request.version;
        if raw.is_empty() {
            if !request.build_id.is_empty() {
                raw = format!("{}.{}", request.deployment_name, request.build_id);
            } else if request.percentage > 0.0 {
                raw = version::UNVERSIONED.into();
            }
        }
        if raw == version::UNVERSIONED && request.percentage == 0.0 && request.build_id.is_empty() {
            raw.clear();
        }
        if request.percentage < 0.0 || request.percentage > 100.0 {
            return Err(ServiceError::invalid_argument(
                "Percentage must be between 0 and 100 (inclusive)",
            )
            .into());
        }
        let args = deployment::SetRampingVersionArgs {
            identity: request.identity.clone(),
            version: raw,
            percentage: request.percentage,
            ignore_missing_task_queues: request.ignore_missing_task_queues,
            conflict_token: request.conflict_token,
            allow_no_pollers: request.allow_no_pollers,
        };
        let route = Route {
            namespace: request.namespace,
            id,
            name: request.deployment_name,
            allow_no_pollers: request.allow_no_pollers,
        };
        let result = self
            .apply_route(
                context,
                route,
                &args.version,
                input("set-ramping-version", &args, request.identity),
            )
            .await?;
        let response: deployment::SetRampingVersionResponse =
            value::to_message(value::first(Some(&result)))
                .map_err(|e| Status::unknown(e.to_string()))?;
        Ok(SetWorkerDeploymentRampingVersionResponse {
            previous_deployment_version: version::external_from_string_v31(
                &response.previous_version,
            ),
            previous_version: response.previous_version,
            previous_percentage: response.previous_percentage,
            conflict_token: response.conflict_token,
        })
    }
}
