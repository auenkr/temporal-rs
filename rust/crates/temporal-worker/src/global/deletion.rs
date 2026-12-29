mod ensure;

use crate::delete_namespace::{
    GENERATE_DELETED_NAMESPACE_NAME, MARK_NAMESPACE_DELETED, RENAME_NAMESPACE,
    generate_deleted_namespace_name, mark_namespace_deleted, rename_namespace,
    resolution::{NamespaceReader, get_namespace_info},
    validation::{
        CHECK_NEXUS, CHECK_PROTECTED, EndpointPages, GET_INFO, validate_nexus, validate_protected,
    },
};
use std::sync::Arc;
use temporal_dynamicconfig::{Collection, keys};
use temporal_persistence::manager::MetadataManager;
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_worker_versioning::search_attributes::WorkflowCounter;
use temporal_workflow::{Error, Registry, value};

/// Local reads for a single disposable namespace. No workflow or remote activity.
#[derive(Clone)]
pub struct ReclaimVisibility {
    pub(super) namespace: String,
    id: String,
    counter: Arc<dyn WorkflowCounter>,
    pages: Option<Arc<dyn super::VisibilityPages>>,
}

impl ReclaimVisibility {
    pub fn new(
        namespace: &str,
        id: &str,
        counter: Arc<dyn WorkflowCounter>,
    ) -> Result<Self, String> {
        super::check_namespace(namespace)?;
        if !namespace
            .strip_prefix("evals-reclaim-")
            .is_some_and(|suffix| {
                !suffix.is_empty()
                    && suffix
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
            || id.is_empty()
            || id.trim() != id
        {
            return Err("expected a dedicated reclaim eval namespace and ID".into());
        }
        Ok(Self {
            namespace: namespace.into(),
            id: id.into(),
            counter,
            pages: None,
        })
    }

    pub fn with_pages(mut self, pages: Arc<dyn super::VisibilityPages>) -> Result<Self, String> {
        if self.pages.is_some() {
            return Err("duplicate reclaim page reader".into());
        }
        self.pages = Some(pages);
        Ok(self)
    }

    pub fn register(&self, registry: &mut Registry) {
        if let Some(pages) = &self.pages {
            super::reclaim_pages::register(registry, &self.namespace, &self.id, pages.clone());
        }
        let namespace = self.namespace.clone();
        registry.activity("IsAdvancedVisibilityActivity", move |context, input| {
            let namespace = namespace.clone();
            async move {
                let [name] = arguments::<1>(context.info.is_local, input)?;
                if name != namespace {
                    return Err(invalid_scope());
                }
                Ok(Some(value::single(value::json(&true))))
            }
        });
        let reader = self.clone();
        registry.activity(
            "CountExecutionsAdvVisibilityActivity",
            move |context, input| {
                let reader = reader.clone();
                async move {
                    let [id, name] = arguments::<2>(context.info.is_local, input)?;
                    if id != reader.id || name != reader.namespace {
                        return Err(invalid_scope());
                    }
                    let query =
                        temporal_searchattribute::sadefs::query_with_any_namespace_division("");
                    let count = reader
                        .counter
                        .count_workflows(&id, &name, &query)
                        .await
                        .map_err(|err| crate::service_error(&err))?;
                    Ok(Some(value::single(value::json(&count))))
                }
            },
        );
    }
}

fn invalid_scope() -> Error {
    Error::application("invalid reclaim visibility scope", "InvalidArgument", true)
}

fn arguments<const COUNT: usize>(
    local: bool,
    input: Option<Payloads>,
) -> Result<[String; COUNT], Error> {
    if !local {
        return Err(Error::application("local activity required", "", true));
    }
    let payloads = input.unwrap_or_default().payloads;
    if payloads.len() != COUNT {
        return Err(Error::application("invalid argument count", "", true));
    }
    let mut result = std::array::from_fn(|_| String::new());
    for (slot, payload) in result.iter_mut().zip(&payloads) {
        *slot = value::from_json(Some(payload))
            .map_err(|error| Error::application(error.to_string(), "", true))?;
    }
    Ok(result)
}

pub(super) struct Activities {
    pub metadata: MetadataManager,
    pub endpoints: Arc<dyn EndpointPages + Send>,
    pub current_cluster: String,
}

async fn lookup_info(
    reader: &dyn NamespaceReader,
    cluster: &str,
    local: bool,
    input: Option<Payloads>,
) -> Result<Option<Payloads>, Error> {
    let [id, name] = arguments::<2>(local, input)?;
    let info = get_namespace_info(reader, cluster, &id, &name).await?;
    Ok(Some(value::single(value::json(&info))))
}

pub fn register_namespace_lookup(
    registry: &mut Registry,
    reader: MetadataManager,
    cluster: String,
) {
    registry.activity(GET_INFO, move |context, input| {
        let reader = reader.clone();
        let cluster = cluster.clone();
        async move { lookup_info(&reader, &cluster, context.info.is_local, input).await }
    });
}

/// Go returns time.Duration as signed JSON nanoseconds, including non-positive overrides.
pub fn register_cache_refresh_interval(registry: &mut Registry, config: &Arc<Collection>) {
    let interval = keys::NAMESPACE_CACHE_REFRESH_INTERVAL.get(config);
    registry.activity("GetNamespaceCacheRefreshInterval", move |context, input| {
        let interval = interval.clone();
        async move {
            arguments::<0>(context.info.is_local, input)?;
            Ok(Some(value::single(value::json(&interval.get().as_nanos()))))
        }
    });
}

/// Resolve the protection list at execution time, even for an existing poller.
pub fn register_protected_namespaces(registry: &mut Registry, config: &Arc<Collection>) {
    let protected = keys::PROTECTED_NAMESPACES.get(config);
    registry.activity(CHECK_PROTECTED, move |context, input| {
        let protected = protected.clone();
        async move {
            let [name] = arguments::<1>(context.info.is_local, input)?;
            validate_protected(&name, &protected.get())?;
            Ok(None)
        }
    });
}

/// Only endpoint listing is available to this local activity.
pub fn register_nexus_validation(
    registry: &mut Registry,
    config: &Arc<Collection>,
    endpoints: Arc<dyn EndpointPages + Send>,
) {
    let bypass = keys::ALLOW_DELETE_NAMESPACE_IF_NEXUS_ENDPOINT_TARGET.get(config);
    let size = keys::NEXUS_ENDPOINT_LIST_DEFAULT_PAGE_SIZE.get(config);
    registry.activity(CHECK_NEXUS, move |context, input| {
        let endpoints = endpoints.clone();
        let size = size.clone();
        let bypass = bypass.clone();
        async move {
            let [id, name] = arguments::<2>(context.info.is_local, input)?;
            validate_nexus(&*endpoints, &id, &name, bypass.get(), || {
                i32::try_from(size.get()).unwrap_or(-1)
            })
            .await?;
            Ok(None)
        }
    });
}

pub(super) fn register(registry: &mut Registry, activities: &Activities) {
    let metadata = activities.metadata.clone();
    register_namespace_lookup(
        registry,
        metadata.clone(),
        activities.current_cluster.clone(),
    );
    let mark = metadata.clone();
    registry.activity(MARK_NAMESPACE_DELETED, move |context, input| {
        let mark = mark.clone();
        async move {
            let [name] = arguments::<1>(context.info.is_local, input)?;
            mark_namespace_deleted(&mark, &name)
                .await
                .map_err(|error| crate::service_error(&error))?;
            Ok(None)
        }
    });
    let lookup = metadata.clone();
    registry.activity(GENERATE_DELETED_NAMESPACE_NAME, move |context, input| {
        let lookup = lookup.clone();
        async move {
            let [id, name] = arguments::<2>(context.info.is_local, input)?;
            let deleted = generate_deleted_namespace_name(&lookup, &id, &name)
                .await
                .map_err(|error| Error::application(error.to_string(), "", false))?;
            Ok(Some(value::single(value::json(&deleted))))
        }
    });
    registry.activity(RENAME_NAMESPACE, move |context, input| {
        let metadata = metadata.clone();
        async move {
            let [id, previous, new] = arguments::<3>(context.info.is_local, input)?;
            rename_namespace(&metadata, None, &id, &previous, &new)
                .await
                .map_err(|error| crate::service_error(&error))?;
            Ok(None)
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_common::error::ServiceError;
    use temporal_persistence::types::GetNamespaceRequest;
    use temporal_proto::temporal::server::api::persistence::v1::{NamespaceDetail, NamespaceInfo};

    struct Reader;

    #[async_trait::async_trait]
    impl NamespaceReader for Reader {
        async fn read(
            &self,
            request: &GetNamespaceRequest,
        ) -> Result<Option<NamespaceDetail>, ServiceError> {
            assert!(request.name.is_empty());
            if request.id == "missing" {
                return Err(ServiceError::namespace_not_found(&request.id));
            }
            assert_eq!(request.id, "id");
            Ok(Some(NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: request.id.clone(),
                    name: "renamed".into(),
                    ..Default::default()
                }),
                failover_version: 1,
                ..Default::default()
            }))
        }
    }

    #[tokio::test]
    async fn lookup_preserves_resolution_and_error_cause() {
        let input = |id: &str| {
            Some(Payloads {
                payloads: vec![value::json(id), value::json("")],
            })
        };
        let remote = lookup_info(&Reader, "west", false, input("unexpected")).await;
        assert!(remote.is_err());
        let result = lookup_info(&Reader, "west", true, input("id"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.payloads.len(), 1);
        let info: serde_json::Value = value::from_json(result.payloads.first()).unwrap();
        assert_eq!(info["NamespaceID"], "id");
        assert_eq!(info["Namespace"], "renamed");
        assert_eq!(info["CurrentCluster"], "west");
        assert_eq!(info["CanDeleteFromCurrentCluster"], false);
        let error = lookup_info(&Reader, "west", true, input("missing"))
            .await
            .unwrap_err();
        assert_eq!(error.application_info().unwrap().r#type, "InvalidArgument");
        assert!(error.failure().cause.is_some());
    }

    #[test]
    fn local_only_ordered_strings() {
        let name = value::single(value::json("previous"));
        assert!(arguments::<1>(false, Some(name.clone())).is_err());
        assert_eq!(arguments::<1>(true, Some(name)).unwrap(), ["previous"]);
        let mut input = Payloads {
            payloads: vec![value::json("id"), value::json("previous")],
        };
        assert!(arguments::<2>(false, Some(input.clone())).is_err());
        assert!(arguments::<3>(true, Some(input.clone())).is_err());
        assert_eq!(
            arguments::<2>(true, Some(input.clone())).unwrap(),
            ["id", "previous"]
        );
        input.payloads.push(value::json("deleted"));
        assert_eq!(
            arguments::<3>(true, Some(input.clone())).unwrap(),
            ["id", "previous", "deleted"]
        );
        input.payloads[2] = value::json(&42);
        assert!(arguments::<3>(true, Some(input)).is_err());
    }
}
