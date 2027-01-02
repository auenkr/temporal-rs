//! Local V2 verification uses the pinned Go default verifier (target exists).
use super::*;
use temporal_common::timestamp::from_proto_timestamp;
use temporal_namespace::Namespace;
use temporal_proto::temporal::{
    api::enums::v1::ResourceExhaustedCause, server::api::enums::v1::WorkflowExecutionState,
};

#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Verify {
    namespace: String,
    #[serde(rename = "NamespaceID")]
    id: String,
    target_cluster_name: String,
    #[serde(default)]
    target_cluster_endpoint: String,
    verify_interval: u64,
    executions: Vec<Execution>,
}

fn direct<T>(body: T) -> Request<T> {
    let mut req = Request::new(body);
    req.metadata_mut()
        .insert("xdc-redirection", "false".parse().unwrap());
    req
}

impl Generate {
    pub(super) async fn verify(
        &self,
        ctx: &ActivityContext,
        input: Option<Payloads>,
        replica: &Replica,
    ) -> Result<Option<Payloads>, Error> {
        let [arg] = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice()) else {
            return Err(invalid());
        };
        let params: Verify = value::from_json(Some(arg)).map_err(|_| invalid())?;
        if params.id != self.id
            || params.namespace != ctx.info.namespace
            || params.target_cluster_name != self.target
            || !params.target_cluster_endpoint.is_empty()
            || params
                .executions
                .iter()
                .any(|e| e.business_id.is_empty() && e.workflow_id.is_empty())
        {
            return Err(invalid());
        }
        let ns = self.namespace(ctx).await?;
        let mut next = 0;
        let mut checkpoint = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(Duration::from_nanos(params.verify_interval)).await;
            let start = next;
            while let Some(entry) = params.executions.get(next) {
                if !self.verified(&ns, replica, entry).await? {
                    break;
                }
                next += 1;
            }
            if next == params.executions.len() {
                return Ok(Some(value::single(value::json(
                    &serde_json::json!({"VerifiedWorkflowCount":next}),
                ))));
            }
            if next > start {
                checkpoint = tokio::time::Instant::now();
            } else if checkpoint.elapsed() > Duration::from_secs(1800) {
                return Err(Error::application(
                    format!(
                        "verifyReplicationTasks was not able to make progress for more than 30 minutes (not retryable): could not find WorkflowExecution: '{}' in TargetCluster: '{}'",
                        params.executions[next].business(),
                        self.target
                    ),
                    "",
                    true,
                ));
            }
        }
    }

    async fn verified(
        &self,
        ns: &Namespace,
        replica: &Replica,
        entry: &Execution,
    ) -> Result<bool, Error> {
        let execution = Some(WorkflowExecution {
            workflow_id: entry.business().into(),
            run_id: entry.run_id.clone(),
        });
        let request = direct(admin::DescribeMutableStateRequest {
            namespace: ns.name().into(),
            execution: execution.clone(),
            archetype_id: entry.archetype_id,
            skip_force_reload: true,
            ..Default::default()
        });
        let Err(status) = replica.describe_mutable_state(request).await else {
            return Ok(true);
        };
        let error = ServiceError::from(status);
        match error.kind() {
            ErrorKind::NotFound(_) => (),
            ErrorKind::NamespaceNotFound(_) => {
                return Err(Error::application(
                    "failed to describe workflow from the remote cluster",
                    "NamespaceNotFound",
                    true,
                ));
            }
            ErrorKind::ResourceExhausted(detail)
                if detail.cause() == ResourceExhaustedCause::BusyWorkflow =>
            {
                return Ok(false);
            }
            _ => {
                return Err(Error::application(
                    format!("failed to describe workflow from the remote cluster: {error}"),
                    "wrapError",
                    false,
                ));
            }
        }
        // A target miss can be retention or an in-flight replication. Only a
        // missing, zombie or expired source counts as successfully skipped.
        let request = direct(history::DescribeMutableStateRequest {
            namespace_id: self.id.clone(),
            execution,
            archetype_id: entry.archetype_id,
            skip_force_reload: true,
        });
        let response = match self.services.history.describe_mutable_state(request).await {
            Ok(r) => r.into_inner(),
            Err(status) => {
                let e = ServiceError::from(status);
                return if matches!(e.kind(), ErrorKind::NotFound(_)) {
                    Ok(true)
                } else {
                    Err(crate::service_error(&e))
                };
            }
        };
        let Some(state) = response.database_mutable_state else {
            return Ok(false);
        };
        if state
            .execution_state
            .as_ref()
            .is_some_and(|s| s.state() == WorkflowExecutionState::Zombie)
        {
            return Ok(true);
        }
        let retention = ns.retention().as_nanos();
        Ok(retention > 0
            && state
                .execution_info
                .and_then(|i| i.close_time)
                .is_some_and(|close| {
                    from_proto_timestamp(Some(&close))
                        .checked_add_signed(chrono::Duration::nanoseconds(retention))
                        .is_some_and(|expiry| expiry < chrono::Utc::now())
                }))
    }
}
impl Execution {
    pub(super) fn business(&self) -> &str {
        if self.business_id.is_empty() {
            &self.workflow_id
        } else {
            &self.business_id
        }
    }
}
