//! Custom search attributes, per visibility store (`operator_handler.go`). SQL stores have aliases of
//! preallocated fields in each namespace. Elasticsearch stores have fields for the whole cluster, in
//! the mapping of the index and the cluster metadata, unless aliases are enabled for them.
use std::{collections::BTreeMap, sync::Arc};

use temporal_common::{
    enums::GoEnum,
    error::{ErrorKind, ServiceError},
    headers::scope,
};
use temporal_dynamicconfig::keys;
use temporal_persistence_visibility_manager::VisibilityManager;
use temporal_proto::temporal::api::{
    enums::v1::IndexedValueType,
    namespace::v1::NamespaceConfig,
    operatorservice::v1::{
        AddSearchAttributesRequest, ListSearchAttributesRequest, ListSearchAttributesResponse,
        RemoveSearchAttributesRequest,
    },
    workflowservice::v1::{DescribeNamespaceRequest, UpdateNamespaceRequest},
};
use temporal_searchattribute::{NameTypeMap, TypeMap, sadefs, without_preallocated_fields};

use super::Operator;
use crate::{namespace_handler::ALLOCATED, workflow_handler::Context};

type Aliases = BTreeMap<String, String>;

const ELASTICSEARCH: &str = "elasticsearch";
const ADD: &str = "/temporal.api.operatorservice.v1.OperatorService/AddSearchAttributes";
const REMOVE: &str = "/temporal.api.operatorservice.v1.OperatorService/RemoveSearchAttributes";

impl Operator {
    pub(super) async fn add_attributes(
        &self,
        context: &Context,
        request: &AddSearchAttributesRequest,
    ) -> Result<(), ServiceError> {
        if request.search_attributes.is_empty() {
            return Err(not_set());
        }
        let mut requested = TypeMap::new();
        for (name, raw) in &request.search_attributes {
            if sadefs::is_reserved(name) {
                return Err(ServiceError::invalid_argument(format!(
                    "Search attribute {name} is reserved by system."
                )));
            }
            let value_type = IndexedValueType::try_from(*raw).map_err(|_| {
                ServiceError::invalid_argument(format!("Unknown search attribute type: {raw}."))
            })?;
            requested.insert(name.clone(), value_type);
        }
        for store in self.visibility_stores() {
            if !is_elasticsearch(&*store) {
                self.add_aliases(context, &request.namespace, &requested, &*store)
                    .await?;
                continue;
            }
            // In both modes, so that no field conflicts once aliases are enabled.
            if let Some(name) = requested
                .keys()
                .find(|name| sadefs::is_preallocated_field_of_any_type(name))
            {
                return Err(ServiceError::invalid_argument(format!(
                    "Search attribute {name} is a pre-allocated custom search attribute field name and cannot be registered."
                )));
            }
            if self.elasticsearch_aliases() {
                self.add_aliases(context, &request.namespace, &requested, &*store)
                    .await?;
            } else {
                self.add_fields(context, request, &requested, &*store)
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn remove_attributes(
        &self,
        context: &Context,
        request: &RemoveSearchAttributesRequest,
    ) -> Result<(), ServiceError> {
        if request.search_attributes.is_empty() {
            return Err(not_set());
        }
        let namespace = &request.namespace;
        let names = &request.search_attributes;
        for store in self.visibility_stores() {
            if !is_elasticsearch(&*store) {
                self.remove_aliases(context, namespace, names, &*store)
                    .await?;
                continue;
            }
            if namespace.is_empty() {
                self.authorize_cluster_change(context, REMOVE, request)
                    .await?;
                self.remove_fields(names).await?;
                continue;
            }
            let types = self.attribute_types(store.index_name()).await?;
            let (cluster_level, aliases): (Vec<_>, Vec<_>) = names
                .iter()
                .cloned()
                .partition(|name| is_cluster_level(types.custom(), name));
            if let Some(name) = cluster_level.first() {
                if self.elasticsearch_aliases() {
                    return Err(ServiceError::invalid_argument(format!(
                        "Search attribute {name} is a cluster-level custom search attribute used by every namespace. Remove it without a namespace."
                    )));
                }
                // Before any change, so that a request that is not allowed changes nothing.
                self.authorize_cluster_change(context, REMOVE, request)
                    .await?;
            }
            if !aliases.is_empty() {
                self.remove_aliases(context, namespace, &aliases, &*store)
                    .await?;
            }
            if !cluster_level.is_empty() {
                self.remove_fields(&cluster_level).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn list_attributes(
        &self,
        context: &Context,
        request: &ListSearchAttributesRequest,
    ) -> Result<ListSearchAttributesResponse, ServiceError> {
        let visibility = &self.workflow.stores().visibility;
        let types = self
            .search_attributes
            .search_attributes(visibility.index_name(), true)
            .await
            .map_err(|e| {
                ServiceError::unavailable(format!("unable to read custom search attributes: {e}"))
            })?;
        let custom = if visibility.has_store_name(ELASTICSEARCH) {
            let mut custom = without_preallocated_fields(types.custom());
            if !request.namespace.is_empty() {
                let registry = self.workflow.namespace_registry();
                let namespace = registry.by_name(&request.namespace).await?;
                let mapper = namespace.custom_search_attributes_mapper();
                for (field, value_type) in types.custom() {
                    if sadefs::is_preallocated_field(field, *value_type)
                        && let Ok(alias) = mapper.alias(field, &request.namespace)
                    {
                        // A field of the cluster hides an alias with the same name.
                        custom.entry(alias.to_owned()).or_insert(*value_type);
                    }
                }
            }
            custom
        } else {
            let existing = self.aliases(context, &request.namespace, false).await?;
            types
                .custom()
                .iter()
                .filter_map(|(field, ty)| existing.get(field).map(|alias| (alias.clone(), *ty)))
                .collect()
        };
        let raw = |(name, ty): (String, IndexedValueType)| (name, ty.into());
        Ok(ListSearchAttributesResponse {
            custom_attributes: custom.into_iter().map(raw).collect(),
            system_attributes: types.system().into_iter().map(raw).collect(),
            storage_schema: Default::default(),
        })
    }

    /// The primary store, and the secondary one if there are two.
    fn visibility_stores(&self) -> Vec<Arc<dyn VisibilityManager>> {
        let visibility = &self.workflow.stores().visibility;
        visibility
            .stores()
            .map_or_else(|| vec![visibility.clone()], Vec::from)
    }

    fn elasticsearch_aliases(&self) -> bool {
        keys::ENABLE_ELASTICSEARCH_NAMESPACE_SEARCH_ATTRIBUTE_ALIASES
            .get(&self.dynamic_config)
            .get()
    }

    /// A role in the namespace of the request is not enough to change every namespace.
    async fn authorize_cluster_change<R: Send + Sync + 'static>(
        &self,
        context: &Context,
        api: &'static str,
        request: &R,
    ) -> Result<(), ServiceError> {
        self.chain
            .authorize_cluster_call(api, context.claims(), request)
            .await
    }

    async fn attribute_types(&self, index: &str) -> Result<NameTypeMap, ServiceError> {
        self.search_attributes
            .search_attributes(index, true)
            .await
            .map_err(|e| {
                ServiceError::unavailable(format!("Unable to get search attributes: {e}."))
            })
    }

    /// Adds fields to the index and the cluster metadata.
    async fn add_fields(
        &self,
        context: &Context,
        request: &AddSearchAttributesRequest,
        requested: &TypeMap,
        store: &dyn VisibilityManager,
    ) -> Result<(), ServiceError> {
        self.authorize_cluster_change(context, ADD, request).await?;
        let index = store.index_name();
        let types = self.attribute_types(index).await?;
        // A name that is an alias already must not get a second field.
        let aliases = self.optional_aliases(context, &request.namespace).await?;
        let (known, added): (TypeMap, TypeMap) = requested
            .iter()
            .map(|(name, ty)| (name.clone(), *ty))
            .partition(|(name, _)| {
                types.is_defined(name) || aliases.values().any(|alias| alias == name)
            });
        for name in known.keys() {
            tracing::warn!(index, attribute = %name, "Search attribute already exists.");
        }
        if added.is_empty() {
            return Ok(());
        }
        store.add_search_attributes(&added).await.map_err(unsaved)?;
        let mut custom = types.custom().clone();
        custom.extend(added);
        self.save_fields(index, custom).await
    }

    /// Like Go, this changes the primary index, whichever store it is called for. The field stays in
    /// the mappings.
    async fn remove_fields(&self, names: &[String]) -> Result<(), ServiceError> {
        let index = self.workflow.stores().visibility.index_name();
        let types = self.attribute_types(index).await?;
        let mut custom = types.custom().clone();
        for name in names {
            if types.is_defined(name) && custom.remove(name).is_none() {
                return Err(not_custom(name));
            }
        }
        if custom.len() == types.custom().len() {
            return Ok(());
        }
        self.save_fields(index, custom).await
    }

    async fn save_fields(&self, index: &str, custom: TypeMap) -> Result<(), ServiceError> {
        self.search_attributes
            .save_search_attributes(&scope::current_caller(), index, custom)
            .await
            .map_err(unsaved)
    }

    async fn add_aliases(
        &self,
        context: &Context,
        namespace: &str,
        requested: &TypeMap,
        store: &dyn VisibilityManager,
    ) -> Result<(), ServiceError> {
        let types = self.attribute_types(store.index_name()).await?;
        let existing = self.aliases(context, namespace, true).await?;
        let changes = allocate(&types, &existing, requested)?;
        self.save_aliases(context, namespace, changes).await
    }

    async fn remove_aliases(
        &self,
        context: &Context,
        namespace: &str,
        names: &[String],
        store: &dyn VisibilityManager,
    ) -> Result<(), ServiceError> {
        let types = self.attribute_types(store.index_name()).await?;
        let existing = self.aliases(context, namespace, true).await?;
        let mut changes = Aliases::new();
        for name in names {
            if let Some((field, _)) = existing.iter().find(|(_, alias)| *alias == name) {
                changes.insert(field.clone(), String::new());
            } else if types.is_defined(name) {
                return Err(not_custom(name));
            }
        }
        self.save_aliases(context, namespace, changes).await
    }

    /// The aliases of a namespace by field. `write` requires that it is active here.
    async fn aliases(
        &self,
        context: &Context,
        namespace: &str,
        write: bool,
    ) -> Result<Aliases, ServiceError> {
        if namespace.is_empty() {
            return Err(ServiceError::invalid_argument(
                "Namespace is not set on request.",
            ));
        }
        let response = self
            .frontend
            .describe_namespace(context.call(DescribeNamespaceRequest {
                namespace: namespace.into(),
                ..Default::default()
            }))
            .await
            .map_err(|e| unreadable(namespace, e.message()))?
            .into_inner();
        if write && response.is_global_namespace {
            let active = response
                .replication_config
                .unwrap_or_default()
                .active_cluster_name;
            if !active.is_empty() && active != self.current_cluster {
                return Err(ServiceError::namespace_not_active(
                    namespace,
                    &self.current_cluster,
                    &active,
                ));
            }
        }
        Ok(response
            .config
            .unwrap_or_default()
            .custom_search_attribute_aliases)
    }

    /// Fields of the cluster need no namespace, so it may be empty or missing.
    async fn optional_aliases(
        &self,
        context: &Context,
        namespace: &str,
    ) -> Result<Aliases, ServiceError> {
        if namespace.is_empty() {
            return Ok(Aliases::new());
        }
        let request = context.call(DescribeNamespaceRequest {
            namespace: namespace.into(),
            ..Default::default()
        });
        match self.frontend.describe_namespace(request).await {
            Ok(response) => Ok(response
                .into_inner()
                .config
                .unwrap_or_default()
                .custom_search_attribute_aliases),
            Err(status) => {
                let message = status.message().to_owned();
                match ServiceError::from(status).kind() {
                    ErrorKind::NamespaceNotFound(_) => Ok(Aliases::new()),
                    _ => Err(unreadable(namespace, &message)),
                }
            }
        }
    }

    async fn save_aliases(
        &self,
        context: &Context,
        namespace: &str,
        changes: Aliases,
    ) -> Result<(), ServiceError> {
        if changes.is_empty() {
            return Ok(());
        }
        self.frontend
            .update_namespace(context.call(UpdateNamespaceRequest {
                namespace: namespace.into(),
                config: Some(NamespaceConfig {
                    custom_search_attribute_aliases: changes,
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .await
            .map_err(|e| {
                if e.message() == ALLOCATED {
                    ServiceError::unavailable("Generated search attributes mapping unavailable.")
                } else {
                    unsaved(e.message())
                }
            })?;
        Ok(())
    }
}

fn is_elasticsearch(store: &dyn VisibilityManager) -> bool {
    store
        .store_names()
        .first()
        .is_some_and(|n| n == ELASTICSEARCH)
}

/// Whether every namespace can use this name for a field of the cluster.
fn is_cluster_level(custom: &TypeMap, name: &str) -> bool {
    custom
        .get(name)
        .is_some_and(|ty| !sadefs::is_preallocated_field(name, *ty))
}

fn not_set() -> ServiceError {
    ServiceError::invalid_argument("SearchAttributes are not set on request.")
}

fn not_custom(name: &str) -> ServiceError {
    ServiceError::invalid_argument(format!(
        "Unable to remove non-custom search attributes: {name}."
    ))
}

fn unsaved(error: impl std::fmt::Display) -> ServiceError {
    ServiceError::unavailable(format!("Unable to save search attributes: {error}."))
}

fn unreadable(namespace: &str, message: &str) -> ServiceError {
    ServiceError::unavailable(format!(
        "Unable to get namespace {namespace} info with error: {message}"
    ))
}

fn allocate(
    types: &NameTypeMap,
    existing: &Aliases,
    requested: &TypeMap,
) -> Result<Aliases, ServiceError> {
    let mut changes = Aliases::new();
    for (name, ty) in requested {
        if existing.values().any(|alias| alias == name) || is_cluster_level(types.custom(), name) {
            continue;
        }
        let mut fields = types
            .custom()
            .iter()
            .filter(|(field, t)| *t == ty && sadefs::is_preallocated_field(field, *ty));
        let count = fields.clone().count();
        let Some((field, _)) = fields
            .find(|(field, _)| !existing.contains_key(*field) && !changes.contains_key(*field))
        else {
            return Err(ServiceError::invalid_argument(format!(
                "Unable to create search attributes: cannot have more than {count} search attribute of type {}.",
                ty.go_name()
            )));
        };
        changes.insert(field.clone(), name.clone());
    }
    Ok(changes)
}

#[cfg(test)]
mod tests {
    use temporal_common::authorization::{Claims, DefaultAuthorizer, Role};

    use super::*;
    use crate::chain::testing::{NAMESPACE, Setup};

    #[tokio::test]
    async fn changes_of_the_cluster_need_a_role_in_the_system() {
        let (chain, _) = Setup {
            authorizer: Arc::new(DefaultAuthorizer),
            ..Default::default()
        }
        .chain();
        let request = AddSearchAttributesRequest {
            namespace: NAMESPACE.into(),
            ..Default::default()
        };
        let of_namespace = Claims {
            namespaces: [(NAMESPACE.to_owned(), Role::ADMIN)].into(),
            ..Default::default()
        };
        let of_system = Claims {
            system: Role::ADMIN,
            ..Default::default()
        };
        for api in [ADD, REMOVE] {
            for claims in [None, Some(&of_namespace)] {
                let result = chain.authorize_cluster_call(api, claims, &request).await;
                let error = result.unwrap_err();
                assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
            }
            chain
                .authorize_cluster_call(api, Some(&of_system), &request)
                .await
                .unwrap();
        }
    }

    #[test]
    fn allocate_only_free_fields_of_requested_type() {
        let kind = IndexedValueType::Keyword;
        let types = NameTypeMap::new(
            [
                ("Keyword01".into(), kind),
                ("Keyword02".into(), kind),
                ("Shared".into(), kind),
                ("Int01".into(), IndexedValueType::Int),
            ]
            .into(),
        );
        let existing = [("Keyword01".into(), "Old".into())].into();
        let request = |names: &[&str]| -> TypeMap {
            names.iter().map(|name| (name.to_string(), kind)).collect()
        };
        assert_eq!(
            allocate(&types, &existing, &request(&["Old", "Shared", "New"])).unwrap(),
            [("Keyword02".into(), "New".into())].into()
        );
        assert!(allocate(&types, &existing, &request(&["New", "Another"])).is_err());
    }

    #[test]
    fn preallocated_fields_belong_to_namespaces() {
        let custom = [
            ("Keyword01".into(), IndexedValueType::Keyword),
            ("Keyword02".into(), IndexedValueType::Int),
            ("Shared".into(), IndexedValueType::Int),
        ]
        .into();
        assert!(!is_cluster_level(&custom, "Keyword01"));
        assert!(is_cluster_level(&custom, "Keyword02"));
        assert!(is_cluster_level(&custom, "Shared"));
        assert!(!is_cluster_level(&custom, "Missing"));
    }
}
