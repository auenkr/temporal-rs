//! History checks deployment membership before resetting a run or updating its options.
use super::*;
use async_trait::async_trait;
use matching::matching_service_server::MatchingService;
use temporal_common::cache::{Lru, Options};
use temporal_common::metrics::Handler;
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::workflow::v1::VersioningOverride;
use temporal_proto::temporal::api::workflowservice::v1::SignalWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_proto::temporal::server::api::matchingservice::v1 as matching;
use temporal_worker_versioning::membership::{self, Membership, MembershipChecker, MembershipKey};
use temporal_worker_versioning::{
    WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX, overrides, version,
};
use tonic::Request;
use uuid::Uuid;

struct Client(Arc<dyn MatchingService>);

#[async_trait]
impl membership::MatchingClient for Client {
    async fn check_task_queue_version_membership(
        &self,
        request: matching::CheckTaskQueueVersionMembershipRequest,
    ) -> std::result::Result<matching::CheckTaskQueueVersionMembershipResponse, ServiceError> {
        Ok(self
            .0
            .check_task_queue_version_membership(Request::new(request))
            .await?
            .into_inner())
    }

    async fn get_task_queue_user_data(
        &self,
        request: matching::GetTaskQueueUserDataRequest,
    ) -> std::result::Result<matching::GetTaskQueueUserDataResponse, ServiceError> {
        Ok(self
            .0
            .get_task_queue_user_data(Request::new(request))
            .await?
            .into_inner())
    }
}

struct Entries(Lru<MembershipKey, Membership>);

impl membership::Cache<MembershipKey, Membership> for Entries {
    fn get(&self, key: &MembershipKey) -> Option<Membership> {
        self.0.get(key)
    }

    fn put(&self, key: MembershipKey, value: Membership) {
        self.0.put(key, value);
    }
}

/// One cache per History host, shared across shards.
pub struct ResetVersions {
    checker: MembershipChecker,
    history: Arc<dyn HistoryService>,
    signaled: Arc<Lru<(String, String), i64>>,
}

impl ResetVersions {
    pub fn new(
        matching: Arc<dyn MatchingService>,
        history: Arc<dyn HistoryService>,
        dynamic: &Arc<temporal_dynamicconfig::Collection>,
        metrics: &Handler,
    ) -> Self {
        let ttl = keys::VERSION_MEMBERSHIP_CACHE_TTL.get(dynamic).get();
        let entries = Entries(Lru::new(
            keys::VERSION_MEMBERSHIP_CACHE_MAX_SIZE.get(dynamic).get(),
            Options {
                ttl: ttl.max(temporal_common::go::Duration::from_secs(1)),
                ..Default::default()
            },
        ));
        let cache = membership::MembershipCache::new(Box::new(entries), metrics);
        Self {
            checker: MembershipChecker::new(Arc::new(Client(matching)), Arc::new(cache)),
            history,
            signaled: Arc::new(Lru::new(
                keys::REACTIVATION_SIGNAL_DEDUP_CACHE_MAX_SIZE
                    .get(dynamic)
                    .get(),
                Options::default(),
            )),
        }
    }

    pub(super) async fn validate(
        &self,
        namespace: &str,
        queue: &str,
        value: &VersioningOverride,
    ) -> Result<Option<(String, i64)>> {
        let result = self.eligibility(namespace, queue, value).await?;
        Ok(Self::signal_target(result, value))
    }

    pub(super) async fn eligibility(
        &self,
        namespace: &str,
        queue: &str,
        value: &VersioningOverride,
    ) -> Result<membership::Reactivation> {
        Ok(self
            .checker
            .validate_override(namespace, queue, TaskQueueType::Workflow, value)
            .await?)
    }

    pub(super) fn signal_target(
        result: membership::Reactivation,
        value: &VersioningOverride,
    ) -> Option<(String, i64)> {
        if result.should_skip {
            return None;
        }
        overrides::target_version(value).map(|target| {
            let name = version::external_to_string(Some(&target));
            (
                format!("{WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX}:{name}"),
                result.revision,
            )
        })
    }

    /// Go signals only after persistence. A signal failure cannot undo that commit.
    pub(super) fn reactivate(
        &self,
        namespace_id: &str,
        namespace: &str,
        workflow_id: String,
        revision: i64,
    ) {
        let key = (namespace_id.to_owned(), workflow_id.clone());
        if self.signaled.get(&key).is_some_and(|old| old >= revision) {
            return;
        }
        let request_id = Uuid::new_v5(
            &Uuid::nil(),
            format!("reactivation-signal:{revision}").as_bytes(),
        );
        let request = api::SignalWorkflowExecutionRequest {
            namespace_id: namespace_id.to_owned(),
            signal_request: Some(SignalWorkflowExecutionRequest {
                namespace: namespace.to_owned(),
                workflow_execution: Some(WorkflowExecution {
                    workflow_id,
                    ..Default::default()
                }),
                signal_name: "reactivate-version".into(),
                identity: "history-service".into(),
                request_id: request_id.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let history = self.history.clone();
        let signaled = self.signaled.clone();
        tokio::spawn(async move {
            match history
                .signal_workflow_execution(Request::new(request))
                .await
            {
                Ok(_) => {
                    signaled.put(key, revision);
                }
                Err(error) => {
                    tracing::warn!(%error, "could not signal deployment version after reset")
                }
            }
        });
    }
}

impl WorkflowApi {
    pub fn with_reset_versions(mut self, versions: Arc<ResetVersions>) -> Self {
        self.reset_versions = Some(versions);
        self
    }
}
