//! Finds the namespace of a request and checks its state
//! (`common/rpc/interceptor/{namespace,namespace_validator,namespace_handover}.go`).

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use prost::Message;
use temporal_common::{
    api,
    error::{ErrorKind, ServiceError},
};
use temporal_dynamicconfig::{Collection, Global, Property, keys};
use temporal_namespace::{CallbackId, Namespace, Registry};
use temporal_proto::temporal::{
    api::{
        enums::v1::{NamespaceState, ReplicationState},
        operatorservice::v1 as operator,
        workflowservice::v1::{
            DescribeNamespaceRequest, RegisterNamespaceRequest, RespondQueryTaskCompletedRequest,
        },
    },
    server::api::{
        adminservice::v1 as admin,
        token::v1::{QueryTask, Task},
    },
};
use tokio::sync::Notify;

use super::telemetry::downcast;
use crate::{
    namespace_rules::{allowed_during_handover, allowed_states},
    request::ApiRequest,
};

/// Left for the answer when a request waits until close to its deadline.
const HANDOVER_TAIL_ROOM: Duration = Duration::from_millis(100);

fn namespace_not_set() -> ServiceError {
    ServiceError::invalid_argument("Namespace not set on request.")
}

pub(super) struct Namespaces {
    pub registry: Arc<Registry>,
    enforce_token: Property<bool, Global>,
    max_length: Property<i64, Global>,
    refresh_interval: Property<temporal_common::go::Duration, Global>,
}

impl Namespaces {
    pub fn new(registry: Arc<Registry>, config: &Arc<Collection>) -> Self {
        Self {
            registry,
            enforce_token: keys::ENABLE_TOKEN_NAMESPACE_ENFORCEMENT.get(config),
            max_length: keys::MAX_ID_LENGTH_LIMIT.get(config),
            refresh_interval: keys::NAMESPACE_CACHE_REFRESH_INTERVAL.get(config),
        }
    }

    /// The name of the namespace, for metrics, limits and redirection.
    pub async fn name(
        &self,
        method: &str,
        request: &dyn ApiRequest,
    ) -> Result<String, ServiceError> {
        if let Some(request) = downcast::<RegisterNamespaceRequest>(request) {
            // Not looked up, because the registry would remember that it does not exist.
            Ok(request.namespace.clone())
        } else if let Some(name) = request.namespace() {
            self.registry.by_name(name).await?;
            Ok(name.to_owned())
        } else if let Some(id) = request.namespace_id() {
            Ok(self.registry.by_id(id).await?.name().to_owned())
        } else {
            Err(ServiceError::internal(format!(
                "unable to extract namespace info from request of {method}"
            )))
        }
    }

    /// Workers may leave out the namespace if the request has a task token.
    pub async fn fill_in(&self, request: &mut dyn ApiRequest) -> Result<(), ServiceError> {
        if request.namespace() == Some("")
            && let Some(namespace) = self.token_namespace(request).await?
            && let Some(name) = request.namespace_mut()
        {
            namespace.name().clone_into(name);
        }
        let length = request.namespace().map_or(0, str::len);
        if length as i64 > self.max_length.get() {
            return Err(ServiceError::invalid_argument(
                "Namespace length exceeds limit.",
            ));
        }
        Ok(())
    }

    /// Checks that the namespace exists and that its state permits the call.
    pub async fn check(
        &self,
        method: &str,
        request: &dyn ApiRequest,
    ) -> Result<(), ServiceError> {
        let Some(namespace) = self.find(request).await? else {
            return Ok(());
        };
        let allowed = allowed_states(method);
        if !allowed.contains(&namespace.state()) {
            return Err(ServiceError::namespace_invalid_state(
                namespace.name(),
                namespace.state(),
                allowed,
            ));
        }
        if namespace.replication_state() == ReplicationState::Handover
            && !allowed_during_handover(method)
        {
            return Err(ServiceError::namespace_handover());
        }
        Ok(())
    }

    /// The namespace of the token, if there is one, otherwise the one of the request.
    async fn find(
        &self,
        request: &dyn ApiRequest,
    ) -> Result<Option<Arc<Namespace>>, ServiceError> {
        let Some(of_token) = self.token_namespace(request).await? else {
            return self.named_namespace(request).await;
        };
        // The name does not have to be valid then.
        if let Ok(Some(of_request)) = self.named_namespace(request).await
            && of_request.id() != of_token.id()
            && self.enforce_token.get()
        {
            return Err(ServiceError::invalid_argument(
                "Operation requested with a token from a different namespace.",
            ));
        }
        Ok(Some(of_token))
    }

    async fn token_namespace(
        &self,
        request: &dyn ApiRequest,
    ) -> Result<Option<Arc<Namespace>>, ServiceError> {
        let Some(token) = request.task_token() else {
            return Ok(None);
        };
        if token.is_empty() {
            return Err(ServiceError::invalid_argument(
                "Task token not set on request.",
            ));
        }
        let id = if downcast::<RespondQueryTaskCompletedRequest>(request).is_some() {
            QueryTask::decode(token).map(|token| token.namespace_id)
        } else {
            Task::decode(token).map(|token| token.namespace_id)
        };
        let id = id
            .map_err(|_| ServiceError::invalid_argument("Error deserializing task token."))?;
        if id.is_empty() {
            return Err(namespace_not_set());
        }
        self.registry.by_id(&id).await.map(Some)
    }

    /// `None` if the API does not need an existing namespace.
    async fn named_namespace(
        &self,
        request: &dyn ApiRequest,
    ) -> Result<Option<Arc<Namespace>>, ServiceError> {
        let Some(name) = request.namespace() else {
            return Ok(None);
        };
        match Rule::of(request) {
            Rule::Name => {
                if name.is_empty() {
                    return Err(namespace_not_set());
                }
            }
            Rule::OptionalName => {
                if name.is_empty() {
                    return Ok(None);
                }
            }
            Rule::Unchecked => return Ok(None),
            Rule::OnlySet { id } => {
                return if name.is_empty() && id.is_empty() {
                    Err(namespace_not_set())
                } else {
                    Ok(None)
                };
            }
            Rule::NameOrId => {
                let id = request.namespace_id().unwrap_or_default();
                if name.is_empty() && id.is_empty() {
                    return Err(namespace_not_set());
                }
                if !name.is_empty() && !id.is_empty() {
                    return Err(ServiceError::invalid_argument(
                        "Only one of namespace name or Id should be set on request.",
                    ));
                }
                if !id.is_empty() {
                    return self.registry.by_id(id).await.map(Some);
                }
            }
            Rule::NameOrDeletedId => {
                if name.is_empty() {
                    let id = request.namespace_id().unwrap_or_default();
                    if id.is_empty() {
                        return Err(namespace_not_set());
                    }
                    return match self.registry.by_id(id).await {
                        // What is left of a deleted namespace can still be deleted.
                        Err(e) if matches!(e.kind(), ErrorKind::NamespaceNotFound(_)) => Ok(None),
                        result => result.map(Some),
                    };
                }
            }
        }
        self.registry.by_name(name).await.map(Some)
    }

    /// Waits while the namespace is handed over to another cluster. Returns how long that took if
    /// it was necessary, and an error if the handover did not end in time.
    pub async fn wait_for_handover(
        &self,
        method: &str,
        name: &str,
        deadline: Option<DateTime<Utc>>,
    ) -> (Option<Duration>, Result<(), ServiceError>) {
        if !method.starts_with(api::WORKFLOW_SERVICE)
            || name.is_empty()
            || allowed_during_handover(method)
        {
            return (None, Ok(()));
        }
        let start = tokio::time::Instant::now();
        let namespace = match self.registry.by_name(name).await {
            Ok(namespace) => namespace,
            Err(error) => return (None, Err(error)),
        };
        if namespace.replication_state() != ReplicationState::Handover {
            return (None, Ok(()));
        }

        let ended = Arc::new(Notify::new());
        let callback = {
            let (ended, id) = (ended.clone(), namespace.id().to_owned());
            move |namespace: &Arc<Namespace>, deleted: bool| {
                let handover = !deleted
                    && namespace.is_global()
                    && namespace.state() == NamespaceState::Registered
                    && namespace.replication_state() == ReplicationState::Handover;
                if namespace.id() == id && !handover {
                    ended.notify_one();
                }
            }
        };
        let _registration = Registration {
            registry: &self.registry,
            id: self
                .registry
                .register_callback("namespace handover", callback),
        };
        let limit = match deadline {
            Some(deadline) => (deadline - Utc::now())
                .to_std()
                .unwrap_or_default()
                .saturating_sub(HANDOVER_TAIL_ROOM),
            None => self.refresh_interval.get().to_std(),
        };
        let result = tokio::time::timeout(limit, ended.notified()).await;
        (
            Some(start.elapsed()),
            result.map_err(|_| ServiceError::namespace_handover()),
        )
    }
}

/// Ends the callbacks also if the caller gives up.
struct Registration<'a> {
    registry: &'a Registry,
    id: CallbackId,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.registry.unregister_callback(self.id);
    }
}

/// How a request names its namespace.
enum Rule<'a> {
    Name,
    OptionalName,
    /// The API does not depend on the namespace.
    Unchecked,
    /// The handler looks for the namespace itself, but something must be set.
    OnlySet {
        id: &'a str,
    },
    NameOrId,
    /// The namespace may be missing if it is given by ID.
    NameOrDeletedId,
}

impl<'a> Rule<'a> {
    fn of(request: &'a dyn ApiRequest) -> Self {
        fn is<T: 'static>(request: &dyn ApiRequest) -> bool {
            downcast::<T>(request).is_some()
        }

        if let Some(r) = downcast::<DescribeNamespaceRequest>(request) {
            Self::OnlySet { id: &r.id }
        } else if let Some(r) = downcast::<admin::GetNamespaceRequest>(request) {
            let id = match &r.attributes {
                Some(admin::get_namespace_request::Attributes::Id(id)) => id,
                _ => "",
            };
            Self::OnlySet { id }
        } else if is::<RegisterNamespaceRequest>(request) {
            Self::OnlySet { id: "" }
        } else if is::<operator::DeleteNamespaceRequest>(request)
            || is::<operator::SoftDeleteNamespaceRequest>(request)
            || is::<operator::RestoreNamespaceRequest>(request)
            || is::<operator::DescribeNamespaceRestoreRequest>(request)
        {
            Self::NameOrId
        } else if is::<admin::DescribeHistoryHostRequest>(request) {
            Self::Unchecked
        } else if is::<admin::DeleteWorkflowExecutionRequest>(request) {
            Self::NameOrDeletedId
        } else if is::<admin::AddSearchAttributesRequest>(request)
            || is::<admin::RemoveSearchAttributesRequest>(request)
            || is::<admin::GetSearchAttributesRequest>(request)
            || is::<operator::AddSearchAttributesRequest>(request)
            || is::<operator::RemoveSearchAttributesRequest>(request)
            || is::<operator::ListSearchAttributesRequest>(request)
            || is::<admin::ListExecutionsRequest>(request)
            || is::<admin::CountExecutionsRequest>(request)
        {
            Self::OptionalName
        } else if downcast::<admin::StartAdminBatchOperationRequest>(request)
            .is_some_and(|r| r.all_namespaces)
        {
            Self::Unchecked
        } else {
            Self::Name
        }
    }
}

#[cfg(test)]
mod tests;
