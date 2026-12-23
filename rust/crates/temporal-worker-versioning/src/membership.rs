//! Asks matching whether a task queue belongs to a deployment version, and caches the answers.

use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::metrics::defs::CACHE_MISS_COUNTER;
use temporal_common::metrics::{Handler, tags};
use temporal_proto::temporal::api::enums::v1::{TaskQueueType, VersioningBehavior};
use temporal_proto::temporal::api::workflow::v1::VersioningOverride;
use temporal_proto::temporal::api::workflow::v1::versioning_override::Override;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    CheckTaskQueueVersionMembershipRequest, CheckTaskQueueVersionMembershipResponse,
    GetTaskQueueUserDataRequest, GetTaskQueueUserDataResponse,
};

use crate::routing_info::cache_request;
use crate::{ExternalVersion, deployment_data, overrides, version};

/// The calls to matching that this crate needs.
#[async_trait]
pub trait MatchingClient: Send + Sync {
    async fn check_task_queue_version_membership(
        &self,
        request: CheckTaskQueueVersionMembershipRequest,
    ) -> Result<CheckTaskQueueVersionMembershipResponse, ServiceError>;

    async fn get_task_queue_user_data(
        &self,
        request: GetTaskQueueUserDataRequest,
    ) -> Result<GetTaskQueueUserDataResponse, ServiceError>;
}

/// The operations of `common/cache` that this crate needs.
pub trait Cache<K, V>: Send + Sync {
    fn get(&self, key: &K) -> Option<V>;
    fn put(&self, key: K, value: V);
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MembershipKey {
    pub namespace_id: String,
    pub task_queue: String,
    pub task_queue_type: i32,
    pub deployment_name: String,
    pub build_id: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Membership {
    pub is_member: bool,
    pub reactivation: Reactivation,
}

/// Whether to send the version a signal that may reactivate it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reactivation {
    /// The version is current, ramping or draining. False if that is not known.
    pub should_skip: bool,
    /// Part of the request ID of the signal, so that all history hosts send the same one. 0 if
    /// not known.
    pub revision: i64,
}

pub struct MembershipCache {
    cache: Box<dyn Cache<MembershipKey, Membership>>,
    metrics: Handler,
}

impl MembershipCache {
    pub fn new(cache: Box<dyn Cache<MembershipKey, Membership>>, metrics: &Handler) -> Self {
        let metrics = metrics.with_tags(&[tags::Tag::new(tags::CACHE_TYPE, CACHE_TYPE)]);
        Self { cache, metrics }
    }

    pub fn get(&self, key: &MembershipKey) -> Option<Membership> {
        let operation = "VersionMembershipCacheGet";
        let metrics = cache_request(&self.metrics, operation, &key.namespace_id);
        let value = self.cache.get(key);
        if value.is_none() {
            CACHE_MISS_COUNTER.with(&metrics).record(1);
        }
        value
    }

    pub fn put(&self, key: MembershipKey, value: Membership) {
        let operation = "VersionMembershipCachePut";
        cache_request(&self.metrics, operation, &key.namespace_id);
        self.cache.put(key, value);
    }
}

const NOT_IN_TASK_QUEUE: &str = "is not present in task queue";

pub fn not_in_task_queue_message(
    version: &ExternalVersion,
    task_queue: &str,
    task_queue_type: TaskQueueType,
) -> String {
    let kind = match task_queue_type {
        TaskQueueType::Workflow => "Workflow",
        TaskQueueType::Activity => "Activity",
        TaskQueueType::Nexus => "Nexus",
        TaskQueueType::Unspecified => "Unknown",
    };
    let version = version::external_to_string(Some(version));
    format!("Pinned version '{version}' {NOT_IN_TASK_QUEUE} '{task_queue}' of type '{kind}'")
}

/// Batch operations do not retry this error.
pub fn is_not_in_task_queue(error: &ServiceError) -> bool {
    matches!(error.kind(), ErrorKind::FailedPrecondition)
        && error.message().contains(NOT_IN_TASK_QUEUE)
}

/// Looks up memberships in the cache, then in matching.
#[derive(Clone)]
pub struct MembershipChecker {
    client: Arc<dyn MatchingClient>,
    cache: Arc<MembershipCache>,
}

impl MembershipChecker {
    pub fn new(client: Arc<dyn MatchingClient>, cache: Arc<MembershipCache>) -> Self {
        Self { client, cache }
    }

    pub async fn check(
        &self,
        namespace_id: &str,
        task_queue: &str,
        task_queue_type: TaskQueueType,
        version: &ExternalVersion,
    ) -> Result<Membership, ServiceError> {
        let key = MembershipKey {
            namespace_id: namespace_id.to_owned(),
            task_queue: task_queue.to_owned(),
            task_queue_type: task_queue_type as i32,
            deployment_name: version.deployment_name.clone(),
            build_id: version.build_id.clone(),
        };
        if let Some(membership) = self.cache.get(&key) {
            return Ok(membership);
        }
        let membership = self.fetch(&key, version).await?;
        self.cache.put(key, membership);
        Ok(membership)
    }

    /// Whether a workflow task queue belongs to the version.
    pub async fn is_workflow_task_queue_in_version(
        &self,
        namespace_id: &str,
        task_queue: &str,
        version: &ExternalVersion,
    ) -> Result<bool, ServiceError> {
        let workflow = TaskQueueType::Workflow;
        let membership = self.check(namespace_id, task_queue, workflow, version);
        Ok(membership.await?.is_member)
    }

    async fn fetch(
        &self,
        key: &MembershipKey,
        version: &ExternalVersion,
    ) -> Result<Membership, ServiceError> {
        let request = CheckTaskQueueVersionMembershipRequest {
            namespace_id: key.namespace_id.clone(),
            task_queue: key.task_queue.clone(),
            task_queue_type: key.task_queue_type,
            version: Some(version::from_external(version)),
        };
        match self
            .client
            .check_task_queue_version_membership(request)
            .await
        {
            Ok(response) => Ok(Membership {
                is_member: response.is_member,
                reactivation: Reactivation {
                    should_skip: response.should_skip_reactivation,
                    revision: response.revision_number,
                },
            }),
            // Matching can be older than the caller during an upgrade.
            Err(e) if matches!(e.kind(), ErrorKind::Unimplemented) => {
                self.fetch_from_user_data(key, version).await
            }
            Err(e) => Err(e),
        }
    }

    async fn fetch_from_user_data(
        &self,
        key: &MembershipKey,
        version: &ExternalVersion,
    ) -> Result<Membership, ServiceError> {
        let request = GetTaskQueueUserDataRequest {
            namespace_id: key.namespace_id.clone(),
            task_queue: key.task_queue.clone(),
            task_queue_type: key.task_queue_type,
            ..Default::default()
        };
        let response = self.client.get_task_queue_user_data(request).await?;
        let data = response
            .user_data
            .and_then(|u| u.data)
            .and_then(|mut d| d.per_type.remove(&key.task_queue_type))
            .and_then(|t| t.deployment_data);
        Ok(data.map_or_else(Membership::default, |data| {
            let (should_skip, revision) = deployment_data::should_skip_reactivation(
                &data,
                &version.deployment_name,
                &version.build_id,
            );
            Membership {
                is_member: deployment_data::has_version(&data, &version::from_external(version)),
                reactivation: Reactivation {
                    should_skip,
                    revision,
                },
            }
        }))
    }

    /// Validates an override, including that the task queue belongs to its version. Returns
    /// whether the version may need to be reactivated.
    pub async fn validate_override(
        &self,
        namespace_id: &str,
        task_queue: &str,
        task_queue_type: TaskQueueType,
        o: &VersioningOverride,
    ) -> Result<Reactivation, ServiceError> {
        overrides::validate_structure(o)?;
        let version = match &o.r#override {
            Some(Override::Pinned(p)) => p.version.clone(),
            Some(Override::OneTime(o)) => o.target_deployment_version.clone(),
            Some(Override::AutoUpgrade(_)) => None,
            // The format of v0.30, with a deployment, is not checked.
            None if o.behavior == VersioningBehavior::Pinned as i32 && o.deployment.is_none() => {
                version::external_from_string_v31(&o.pinned_version)
            }
            None => None,
        };
        let Some(version) = version else {
            return Ok(Reactivation::default());
        };
        let membership = self
            .check(namespace_id, task_queue, task_queue_type, &version)
            .await?;
        if !membership.is_member {
            return Err(ServiceError::failed_precondition(
                not_in_task_queue_message(&version, task_queue, task_queue_type),
            ));
        }
        Ok(membership.reactivation)
    }
}

const CACHE_TYPE: &str = "version_membership";

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::overrides::tests::{one_time, pinned, test_version, v31, v32};
    use std::collections::HashMap;
    use std::hash::Hash;
    use std::sync::Mutex;
    use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersionData;
    use temporal_proto::temporal::server::api::persistence::v1::{
        DeploymentData, TaskQueueTypeUserData, TaskQueueUserData, VersionedTaskQueueUserData,
        WorkerDeploymentData,
    };

    pub(crate) struct MapCache<K, V>(Mutex<HashMap<K, V>>);

    impl<K, V> Default for MapCache<K, V> {
        fn default() -> Self {
            Self(Mutex::default())
        }
    }

    impl<K: Eq + Hash + Send, V: Clone + Send> Cache<K, V> for MapCache<K, V> {
        fn get(&self, key: &K) -> Option<V> {
            self.0.lock().unwrap().get(key).cloned()
        }

        fn put(&self, key: K, value: V) {
            self.0.lock().unwrap().insert(key, value);
        }
    }

    /// Returns each response once. A call without a response fails the test.
    #[derive(Default)]
    struct Client {
        membership: Mutex<Option<Result<CheckTaskQueueVersionMembershipResponse, ServiceError>>>,
        user_data: Mutex<Option<DeploymentData>>,
    }

    #[async_trait]
    impl MatchingClient for Client {
        async fn check_task_queue_version_membership(
            &self,
            request: CheckTaskQueueVersionMembershipRequest,
        ) -> Result<CheckTaskQueueVersionMembershipResponse, ServiceError> {
            assert_eq!(
                request.version,
                Some(version::from_external(&test_version()))
            );
            self.membership.lock().unwrap().take().expect("no call")
        }

        async fn get_task_queue_user_data(
            &self,
            request: GetTaskQueueUserDataRequest,
        ) -> Result<GetTaskQueueUserDataResponse, ServiceError> {
            let deployment_data = self.user_data.lock().unwrap().take().expect("no call");
            let data = TaskQueueTypeUserData {
                deployment_data: Some(deployment_data),
                ..Default::default()
            };
            Ok(GetTaskQueueUserDataResponse {
                user_data: Some(VersionedTaskQueueUserData {
                    data: Some(TaskQueueUserData {
                        per_type: [(request.task_queue_type, data)].into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            })
        }
    }

    fn checker(client: Client) -> MembershipChecker {
        let cache = MembershipCache::new(Box::new(MapCache::default()), &Handler::noop());
        MembershipChecker::new(Arc::new(client), Arc::new(cache))
    }

    fn responding(membership: Membership) -> MembershipChecker {
        checker(Client {
            membership: Mutex::new(Some(Ok(CheckTaskQueueVersionMembershipResponse {
                is_member: membership.is_member,
                should_skip_reactivation: membership.reactivation.should_skip,
                revision_number: membership.reactivation.revision,
            }))),
            ..Default::default()
        })
    }

    fn cached(membership: Membership, task_queue_type: TaskQueueType) -> MembershipChecker {
        let checker = checker(Client::default());
        let version = test_version();
        let key = MembershipKey {
            namespace_id: "ns".to_owned(),
            task_queue: "tq".to_owned(),
            task_queue_type: task_queue_type as i32,
            deployment_name: version.deployment_name,
            build_id: version.build_id,
        };
        checker.cache.put(key, membership);
        checker
    }

    fn member(should_skip: bool, revision: i64) -> Membership {
        Membership {
            is_member: true,
            reactivation: Reactivation {
                should_skip,
                revision,
            },
        }
    }

    async fn validate(
        checker: &MembershipChecker,
        o: &VersioningOverride,
    ) -> Result<Reactivation, ServiceError> {
        let workflow = TaskQueueType::Workflow;
        checker.validate_override("ns", "tq", workflow, o).await
    }

    fn with_version() -> [VersioningOverride; 3] {
        let behavior = VersioningBehavior::Pinned as i32;
        [
            pinned(Some(test_version())),
            one_time(Some(test_version())),
            v31(behavior, "test-deployment.test-build-id"),
        ]
    }

    #[test]
    fn message() {
        let version = ExternalVersion {
            deployment_name: "prod-deployment".to_owned(),
            build_id: "v2.0.1".to_owned(),
        };
        let message =
            not_in_task_queue_message(&version, "activity-queue", TaskQueueType::Activity);
        assert_eq!(
            message,
            "Pinned version 'prod-deployment:v2.0.1' is not present in task queue \
             'activity-queue' of type 'Activity'"
        );
        assert!(is_not_in_task_queue(&ServiceError::failed_precondition(
            message.clone()
        )));
        assert!(!is_not_in_task_queue(&ServiceError::internal(message)));
    }

    #[tokio::test]
    async fn overrides_without_a_version_need_no_call() {
        let auto_upgrade = VersioningBehavior::AutoUpgrade as i32;
        for o in [v32(Override::AutoUpgrade(true)), v31(auto_upgrade, "")] {
            let result = validate(&checker(Client::default()), &o).await;
            assert_eq!(result, Ok(Reactivation::default()));
        }
        let error = validate(&checker(Client::default()), &pinned(None)).await;
        assert!(matches!(
            error.unwrap_err().kind(),
            ErrorKind::InvalidArgument
        ));
    }

    #[tokio::test]
    async fn validates_with_the_cache_or_a_call() {
        for o in with_version() {
            for m in [member(false, 42), member(true, 0), member(true, 7)] {
                let cached = cached(m, TaskQueueType::Workflow);
                assert_eq!(validate(&cached, &o).await, Ok(m.reactivation));
                let responding = responding(m);
                assert_eq!(validate(&responding, &o).await, Ok(m.reactivation));
                // The answer is cached; the client has no second response.
                assert_eq!(validate(&responding, &o).await, Ok(m.reactivation));
            }
            let no_member = Membership::default();
            for checker in [
                cached(no_member, TaskQueueType::Workflow),
                responding(no_member),
            ] {
                for _ in 0..2 {
                    let error = validate(&checker, &o).await.unwrap_err();
                    assert!(is_not_in_task_queue(&error), "{error:?}");
                }
            }
        }
    }

    #[tokio::test]
    async fn the_cache_tells_task_queue_types_apart() {
        let checker = cached(member(false, 0), TaskQueueType::Activity);
        let responding = responding(Membership::default());
        let workflow = TaskQueueType::Workflow;
        let activity = TaskQueueType::Activity;
        let version = test_version();
        let first = responding.check("ns", "tq", workflow, &version).await;
        assert_eq!(first, Ok(Membership::default()));
        let cached = checker.check("ns", "tq", activity, &version).await;
        assert_eq!(cached, Ok(member(false, 0)));
        assert_eq!(
            responding.cache.get(&MembershipKey {
                namespace_id: "ns".to_owned(),
                task_queue: "tq".to_owned(),
                task_queue_type: activity as i32,
                deployment_name: version.deployment_name,
                build_id: version.build_id,
            }),
            None
        );
    }

    #[tokio::test]
    async fn falls_back_to_user_data() {
        let version = test_version();
        let deployment = WorkerDeploymentData {
            versions: [(
                version.build_id.clone(),
                WorkerDeploymentVersionData::default(),
            )]
            .into(),
            ..Default::default()
        };
        let with_version = DeploymentData {
            deployments_data: [(version.deployment_name.clone(), deployment)].into(),
            ..Default::default()
        };
        for (data, want) in [(with_version, true), (DeploymentData::default(), false)] {
            let checker = checker(Client {
                membership: Mutex::new(Some(Err(ServiceError::unimplemented("not implemented")))),
                user_data: Mutex::new(Some(data)),
            });
            for _ in 0..2 {
                let is_member = checker
                    .is_workflow_task_queue_in_version("ns", "tq", &version)
                    .await;
                assert_eq!(is_member, Ok(want));
            }
        }
    }

    #[tokio::test]
    async fn errors_are_not_cached() {
        let client = Arc::new(Client {
            membership: Mutex::new(Some(Err(ServiceError::internal("broken")))),
            ..Default::default()
        });
        let cache = MembershipCache::new(Box::new(MapCache::default()), &Handler::noop());
        let checker = MembershipChecker::new(client.clone(), Arc::new(cache));
        let version = test_version();
        let check = || checker.is_workflow_task_queue_in_version("ns", "tq", &version);
        assert_eq!(check().await, Err(ServiceError::internal("broken")));
        *client.membership.lock().unwrap() = Some(Ok(CheckTaskQueueVersionMembershipResponse {
            is_member: true,
            ..Default::default()
        }));
        assert_eq!(check().await, Ok(true));
    }
}
