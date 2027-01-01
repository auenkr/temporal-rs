//! Build WorkflowService with routed history and matching clients and configured visibility.
use std::{num::NonZeroUsize, sync::Arc};

use temporal_client::MatchingClient;
use temporal_common::{clock::RealTimeSource, error::ServiceError, tqid};
use temporal_dynamicconfig::keys;
use temporal_frontend::workflow_handler::{MatchingRoutes, Services, Stores, WorkflowHandler};
use temporal_namespace_store::SearchAttributes;
use temporal_nexus::endpoint_registry::EndpointRegistry;
use temporal_persistence_visibility::{
    ManagerConfig, ManagerParams, new_manager,
    store::{ChasmRegistry, SearchAttributeSources},
};
use temporal_proto::temporal::server::chasm::lib::worker::proto::v1::worker_service_server::WorkerService;
use temporal_searchattribute::{CachedManager, NamespaceMapperProvider};
use temporal_validation::search_attributes::Translator;

use crate::startup::Shared;

struct Routes(Arc<dyn MatchingClient>);

impl MatchingRoutes for Routes {
    fn host(&self, partition: &tqid::Partition) -> Result<String, ServiceError> {
        self.0.route(partition)
    }
}

pub async fn workflow_handler(
    shared: &Shared,
    worker_states: Arc<dyn WorkerService>,
    chasm: Arc<dyn ChasmRegistry>,
    http_enabled: bool,
) -> Result<WorkflowHandler, String> {
    let config = &shared.dynamic_config;
    let persistence = &shared.config.persistence;
    let history = shared.clients.history();
    let matching = shared.matching().map_err(|e| e.to_string())?;
    let metadata = shared
        .persistence
        .cluster_metadata_manager()
        .map_err(|e| e.to_string())?;
    let cluster_metadata = Arc::new(SearchAttributes(metadata));
    let provider = Arc::new(CachedManager::new(
        Arc::new(RealTimeSource),
        cluster_metadata.clone(),
        keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ.get(config),
    ));
    let primary = persistence.visibility_store_config();
    let search = primary.elasticsearch.as_ref();
    let mappers = Arc::new(NamespaceMapperProvider::new(
        None,
        shared.namespaces.clone(),
        provider.clone(),
        search.map_or("", |es| es.visibility_index()),
    ));
    let params = ManagerParams {
        attributes: SearchAttributeSources {
            types: provider.clone(),
            mappers: mappers.clone(),
        },
        namespaces: shared.namespaces.clone(),
        chasm: Arc::new(StandaloneRegistry(chasm)),
        custom_store: None,
        metrics: shared.metrics.clone(),
    };
    let scheduler_fields = params
        .chasm
        .mapper(scheduler_archetype_id())
        .ok_or("the scheduler has no search attributes")?;
    let limits = ManagerConfig {
        max_read_qps: keys::VISIBILITY_PERSISTENCE_MAX_READ_QPS.get(config),
        max_write_qps: keys::VISIBILITY_PERSISTENCE_MAX_WRITE_QPS.get(config),
        operator_rps_ratio: keys::OPERATOR_RPS_RATIO.get(config),
        slow_query_threshold: keys::VISIBILITY_PERSISTENCE_SLOW_QUERY_THRESHOLD.get(config),
        read_from_secondary: keys::ENABLE_READ_FROM_SECONDARY_VISIBILITY.get(config),
        shadow_read: keys::VISIBILITY_ENABLE_SHADOW_READ_MODE.get(config),
        secondary_writing_mode: keys::SECONDARY_VISIBILITY_WRITING_MODE.get(config),
    };
    let visibility = if let Some(es) = search {
        if !persistence.secondary_visibility_store.is_empty()
            || !es.secondary_visibility_index().is_empty()
            || primary.sql.is_some()
            || primary.cassandra.is_some()
            || primary.custom_data_store_config.is_some()
        {
            return Err("Frontend Elasticsearch requires a single visibility store".into());
        }
        elasticsearch_manager(es, config, &params, &limits).await?
    } else {
        new_manager(persistence, &params, &limits)
            .await
            .map_err(|e| e.to_string())?
    };
    let translator = Translator {
        provider,
        mappers,
        visibility: visibility.clone(),
    };
    let executions = shared.persistence.execution_manager();
    let execution_store_name = executions.map_err(|e| e.to_string())?.name().to_owned();
    let endpoints = shared.persistence.nexus_endpoint_manager();
    let endpoints = EndpointRegistry::new(
        config,
        matching.clone(),
        Arc::new(endpoints.map_err(|e| e.to_string())?),
    );
    let services = Services {
        history: history.clone(),
        matching_routes: Some(Arc::new(Routes(matching.clone()))),
        matching,
        worker_states,
        stores: Stores {
            visibility,
            cluster_metadata,
            execution_store_name,
        },
    };
    let resolver = shared
        .monitor
        .resolver(shared.name)
        .map_err(|e| e.to_string())?;
    Ok(WorkflowHandler::new(
        config,
        shared.namespaces.clone(),
        shared.cluster.current_cluster_name(),
        services,
        http_enabled,
        translator,
        shared.metrics.clone(),
    )
    .with_deployment_members(config, Arc::new(move || resolver.available_member_count()))
    .with_standalone(history.clone(), history.clone())
    .with_scheduler(history, scheduler_fields)
    .with_endpoint_registry(endpoints))
}

// Frontend only needs the workflow visibility manager. Do not enable an
// unsupported transport by silently dropping its security or routing settings.
async fn elasticsearch_manager(
    es: &temporal_config::elasticsearch::Config,
    config: &Arc<temporal_dynamicconfig::Collection>,
    params: &ManagerParams,
    limits: &ManagerConfig,
) -> Result<Arc<dyn temporal_persistence_visibility_manager::VisibilityManager>, String> {
    use temporal_persistence_visibility::elasticsearch::{
        BulkProcessor, HttpBulkTransport, ProcessorConfig, new_workflow_manager,
    };
    es.validate().map_err(|e| e.to_string())?;
    if es.aws_request_signing.enabled
        || es.tls.is_some()
        || es.enable_sniff
        || es.enable_healthcheck
    {
        return Err("unsupported Elasticsearch transport settings for Frontend".into());
    }
    // The Go client uses url only when urls is empty.
    let (first, rest) = es.urls.split_first().unwrap_or((&es.url, &[]));
    let parse = |url: &temporal_config::elasticsearch::Url| -> Result<reqwest::Url, String> {
        if !matches!(url.scheme.as_str(), "http" | "https")
            || url.host.is_empty()
            || url.host.contains(['/', '@', '?', '#', '\\'])
            || url.user.is_some()
            || !url.opaque.is_empty()
            || !url.raw_path.is_empty()
            || !url.raw_query.is_empty()
            || !url.fragment.is_empty()
            || !url.raw_fragment.is_empty()
            || url.force_query
            || url.omit_host
        {
            return Err("invalid Frontend Elasticsearch endpoint".into());
        }
        let mut endpoint = reqwest::Url::parse(&format!("{}://{}", url.scheme, url.host))
            .map_err(|_| "invalid Frontend Elasticsearch host")?;
        endpoint.set_path(&url.path);
        Ok(endpoint)
    };
    let endpoint = parse(first)?;
    let others = rest.iter().map(parse).collect::<Result<Vec<_>, _>>()?;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| e.to_string())?;
    let http = HttpBulkTransport::with_endpoints(client, endpoint, others, !es.disable_gzip)
        .basic_auth(es.username.clone(), es.password.clone());
    let positive = |value: i64| usize::try_from(value).ok().and_then(NonZeroUsize::new);
    let processor = BulkProcessor::new(
        ProcessorConfig {
            workers: positive(keys::WORKER_ES_PROCESSOR_NUM_OF_WORKERS.get(config).get())
                .ok_or("Elasticsearch worker count must be positive")?,
            actions: positive(keys::WORKER_ES_PROCESSOR_BULK_ACTIONS.get(config).get()),
            bytes: positive(keys::WORKER_ES_PROCESSOR_BULK_SIZE.get(config).get()),
            interval: keys::WORKER_ES_PROCESSOR_FLUSH_INTERVAL
                .get(config)
                .get()
                .to_std(),
        },
        Arc::new(http.clone()),
    );
    Ok(new_workflow_manager(
        es.visibility_index().into(),
        processor,
        keys::WORKER_ES_PROCESSOR_ACK_TIMEOUT.get(config).get(),
        http,
        params,
        limits,
    )
    .await)
}

// Resolve public standalone query names to the same preallocated columns
// registered by go/chasm/lib/{activity,nexusoperation}/library.go.
use temporal_common::farm;
use temporal_persistence_visibility::query::{ChasmMapper, scheduler_archetype_id};
use temporal_proto::temporal::api::enums::v1::IndexedValueType;
use temporal_searchattribute::TypeMap;

pub(crate) struct StandaloneRegistry(pub(crate) Arc<dyn ChasmRegistry>);

struct Fields {
    mapping: &'static [(&'static str, &'static str)],
    types: TypeMap,
    overrides: TypeMap,
}
const ACTIVITY: &[(&str, &str)] = &[
    ("ActivityId", "WorkflowId"),
    ("ActivityType", "TemporalKeyword01"),
    ("ExecutionStatus", "TemporalLowCardinalityKeyword01"),
    ("ExecutionTime", "ExecutionTime"),
    ("TaskQueue", "TaskQueue"),
];
const NEXUS: &[(&str, &str)] = &[
    ("OperationId", "WorkflowId"),
    ("Endpoint", "TemporalKeyword01"),
    ("Service", "TemporalKeyword02"),
    ("Operation", "TemporalKeyword03"),
    ("RequestId", "TemporalKeyword04"),
    ("ExecutionStatus", "TemporalLowCardinalityKeyword01"),
];

/// Only the business ID has an optional Temporal prefix in Go's CHASM mapper.
const SCHEDULER: &[(&str, &str)] = &[
    ("ScheduleId", "WorkflowId"),
    ("ExecutionStatus", "TemporalLowCardinalityKeyword01"),
    ("ScheduleNextActionTime", "TemporalDatetime01"),
    ("ScheduleIdleCloseTime", "TemporalDatetime02"),
    ("ScheduleRunningWorkflowCount", "TemporalInt01"),
    ("ScheduleBufferedStartsCount", "TemporalInt02"),
];

/// The type of a preallocated column, which its name tells.
fn column_type(field: &str) -> IndexedValueType {
    if field.starts_with("TemporalDatetime") {
        IndexedValueType::Datetime
    } else if field.starts_with("TemporalInt") {
        IndexedValueType::Int
    } else {
        IndexedValueType::Keyword
    }
}

impl ChasmRegistry for StandaloneRegistry {
    fn mapper(&self, id: u32) -> Option<Arc<dyn ChasmMapper>> {
        let mut overrides = TypeMap::new();
        let mapping = if id == farm::fingerprint32(b"activity.activity") {
            overrides.insert("ExecutionTime".into(), IndexedValueType::Datetime);
            overrides.insert("TaskQueue".into(), IndexedValueType::Keyword);
            ACTIVITY
        } else if id == farm::fingerprint32(b"nexusoperation.operation") {
            NEXUS
        } else if id == scheduler_archetype_id() {
            SCHEDULER
        } else {
            return self.0.mapper(id);
        };
        let types = mapping
            .iter()
            .map(|&(_, field)| {
                (
                    field.into(),
                    overrides
                        .get(field)
                        .copied()
                        .unwrap_or_else(|| column_type(field)),
                )
            })
            .collect();
        Some(Arc::new(Fields {
            mapping,
            types,
            overrides,
        }))
    }
}

impl ChasmMapper for Fields {
    fn field(&self, alias: &str) -> Option<String> {
        // WithBusinessIDAlias registers a system alias. Ordinary component
        // attributes such as ActivityType still require an exact match.
        let unprefixed = alias.strip_prefix("Temporal");
        self.mapping.iter().find_map(|&(name, field)| {
            (name == alias || (field == "WorkflowId" && unprefixed == Some(name)))
                .then(|| field.to_owned())
        })
    }
    fn alias(&self, field: &str) -> Option<String> {
        self.mapping
            .iter()
            .find(|(_, f)| *f == field)
            .map(|(a, _)| (*a).to_owned())
    }
    fn type_map(&self) -> &TypeMap {
        &self.types
    }
    fn overridden_system_fields(&self) -> &TypeMap {
        &self.overrides
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_common::metrics::Handler;
    use temporal_persistence::sql::db::Dialect;
    use temporal_persistence_visibility::{query::QueryConverter, sql::SqlQueryConverter};
    use temporal_searchattribute::NameTypeMap;

    struct Empty;

    impl ChasmRegistry for Empty {
        fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
            None
        }
    }

    #[test]
    #[ignore = "requires the pinned Go visibility_aliases.go output"]
    fn registered_business_ids() {
        let registry = StandaloneRegistry(Arc::new(Empty));
        assert!(registry.mapper(0).is_none());
        let path = std::env::var("CHASM_ALIAS_ORACLE").unwrap();
        let oracle = std::fs::read_to_string(path).unwrap();
        let mut business_ids = 0;
        assert_eq!(oracle.lines().count(), 36);
        for line in oracle.lines() {
            let mut parts = line.split_whitespace();
            let id = parts.next().unwrap().parse().unwrap();
            let alias = parts.next().unwrap();
            let field = parts.next().unwrap();
            let mapper = registry.mapper(id).unwrap();
            let expected = (field != "-").then_some(field);
            assert_eq!(mapper.field(alias).as_deref(), expected, "{line}");
            if field != "WorkflowId" {
                continue;
            }
            business_ids += 1;
            for dialect in [Dialect::MySql, Dialect::Postgres, Dialect::Sqlite] {
                let store = SqlQueryConverter::new(dialect);
                let mut converter = QueryConverter::new(
                    &store,
                    "test",
                    NameTypeMap::default(),
                    None,
                    &Handler::noop(),
                )
                .with_archetype_id(id)
                .with_chasm_mapper(Some(mapper.clone()));
                let query = format!("{alias} = 'sample'");
                let filter = converter.convert(&query).unwrap().filter.unwrap();
                assert_eq!(
                    filter.to_string(),
                    format!("TemporalNamespaceDivision = '{id}' and workflow_id = 'sample'"),
                    "{line}"
                );
            }
        }
        assert_eq!(business_ids, 6);
    }
}
