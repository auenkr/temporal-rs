//! Data stores with the rate limits of each service (`common/persistence/client`, `service/fx.go`).

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use temporal_common::metrics::{Handler, tags};
use temporal_common::primitives::service;
use temporal_common::quotas::calculator::{QuotaLogger, cluster_aware_quota};
use temporal_config::{Cassandra, Config, DataStore, Persistence, Sql};
use temporal_dynamicconfig::keys::{self, DynamicRateLimitingParams};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, Setting};
use temporal_matching_cassandra::CassandraFactory;
use temporal_membership::{ServiceName, ServiceResolver};
use temporal_persistence::manager::xdc_cache::EventsBlobCache;
use temporal_persistence::manager::{
    Calls, ClientInterceptor, ExecutionOptions, HealthSignals, LimitOptions, ManagerFactory,
    PersistenceLimits, RetryPolicy,
};
use temporal_persistence::sql::db::{Db, Dialect};
use temporal_persistence::sql::{DbKind, SqlFactory, connect};
use temporal_persistence::store::DataStoreFactory;

const XDC_CACHE_TTL: Duration = Duration::from_secs(20);

/// Set once the membership knows the members of the service.
pub(super) type Members = Arc<OnceLock<Arc<dyn ServiceResolver>>>;

fn hosts(members: &Members) -> impl Fn() -> usize + Send + Sync + use<> {
    let members = members.clone();
    move || members.get().map_or(0, |r| r.available_member_count())
}

pub(super) fn cluster_name(config: &Config) -> &str {
    config
        .cluster_metadata
        .as_ref()
        .map_or("", |c| c.current_cluster_name.as_str())
}

enum MainStore<'a> {
    Sql(&'a Sql),
    Cassandra(&'a Cassandra),
}

fn main_store(config: &Persistence) -> Result<MainStore<'_>, String> {
    let unsupported = |what| Err(format!("not implemented in the Rust server: {what}"));
    match config.data_stores.get(&config.default_store) {
        Some(DataStore {
            fault_injection: Some(_),
            ..
        }) => unsupported("faultInjection of a data store"),
        Some(DataStore { sql: Some(sql), .. }) => Ok(MainStore::Sql(sql)),
        Some(DataStore {
            cassandra: Some(settings),
            ..
        }) => Ok(MainStore::Cassandra(settings)),
        _ => unsupported("custom data stores"),
    }
}

/// Fails if a database has an older schema than this server needs. Returns the main database, which is
/// closed already unless it is SQLite.
pub(super) async fn verify_versions(
    config: &Persistence,
    names: &[ServiceName],
) -> Result<Option<Arc<Db>>, String> {
    let main = match main_store(config)? {
        MainStore::Sql(sql) => Some(verify_version(DbKind::Main, sql).await?),
        MainStore::Cassandra(settings) => {
            let certification = cfg!(feature = "cassandra-certification")
                && std::env::var("TEMPORAL_CASSANDRA_CERT").as_deref() == Ok("isolated")
                && matches!(names, [ServiceName::History] | [ServiceName::Frontend])
                && settings.hosts == "127.0.0.1"
                && matches!(settings.port, 0 | 9042)
                && settings.keyspace == "global_active"
                && config.num_history_shards == 4
                && config.secondary_visibility_store.is_empty()
                && config
                    .visibility_store_config()
                    .sql
                    .as_ref()
                    .is_some_and(|sql| {
                        sql.plugin_name == "postgres12"
                            && sql.database_name == "visibility_active"
                            && sql.connect_addr == "127.0.0.1:5432"
                    });
            if names != [ServiceName::Matching] && !certification {
                return Err("Cassandra is supported only in a Matching-only process".into());
            }
            temporal_matching_cassandra::connect(settings)
                .await
                .map_err(|error| error.to_string())?;
            None
        }
    };
    let visibility = config.data_stores.get(&config.visibility_store);
    if let Some(sql) = visibility.and_then(|store| store.sql.as_ref()) {
        verify_version(DbKind::Visibility, sql).await?;
    }
    Ok(main)
}

async fn verify_version(kind: DbKind, sql: &Sql) -> Result<Arc<Db>, String> {
    let check = async {
        let db = connect(kind, sql).await?;
        let result = db.verify_version(kind).await;
        if db.dialect() != Dialect::Sqlite {
            db.close().await;
        }
        result.map(|()| db)
    };
    check
        .await
        .map_err(|e| format!("sql schema version compatibility check failed: {e}"))
}

/// Without rate limits. For the time before there are services.
pub(super) async fn for_startup(
    config: &Config,
    metrics: &Handler,
) -> Result<ManagerFactory, String> {
    let interceptor = ClientInterceptor {
        limits: None,
        metrics: metrics.with_tags(&[tags::service_name(service::SERVER)]),
        signals: None,
        data_loss_metrics: Property::fixed(false),
    };
    factory(config, interceptor, ExecutionOptions::default()).await
}

pub(super) async fn for_service(
    name: ServiceName,
    config: &Config,
    dynamic_config: &Arc<Collection>,
    members: &Members,
    metrics: &Handler,
) -> Result<ManagerFactory, String> {
    let signals = HealthSignals::from_config(dynamic_config, metrics.clone()).map(Arc::new);
    if let Some(signals) = &signals {
        signals.start();
    }
    let limits = limits(name, dynamic_config, members);
    let interceptor = ClientInterceptor {
        limits: PersistenceLimits::new(limits, signals.clone(), metrics),
        metrics: metrics.clone(),
        signals,
        data_loss_metrics: keys::ENABLE_DATA_LOSS_METRICS.get(dynamic_config),
    };
    let size = |n: i64| usize::try_from(n).unwrap_or_default();
    let transaction_size = keys::TRANSACTION_SIZE_LIMIT.get(dynamic_config);
    let best_effort = keys::ENABLE_BEST_EFFORT_DELETE_TASKS_ON_WORKFLOW_UPDATE.get(dynamic_config);
    let cache_size = keys::XDC_CACHE_MAX_SIZE_BYTES.get(dynamic_config).get();
    let options = ExecutionOptions {
        transaction_size_limit: Arc::new(move || size(transaction_size.get())),
        best_effort_delete_tasks: Arc::new(move || best_effort.get()),
        xdc_cache: Some(Arc::new(EventsBlobCache::new(
            size(cache_size),
            XDC_CACHE_TTL,
        ))),
    };
    factory(config, interceptor, options).await
}

async fn factory(
    config: &Config,
    interceptor: ClientInterceptor,
    options: ExecutionOptions,
) -> Result<ManagerFactory, String> {
    let cluster = cluster_name(config);
    let stores: Arc<dyn DataStoreFactory> = match main_store(&config.persistence)? {
        MainStore::Sql(sql) => Arc::new(
            SqlFactory::with_metrics(sql, cluster, &interceptor.metrics)
                .await
                .map_err(|error| error.to_string())?,
        ),
        MainStore::Cassandra(settings) => Arc::new(CassandraFactory::with_cluster(
            temporal_matching_cassandra::connect(settings)
                .await
                .map_err(|error| error.to_string())?,
            cluster,
        )),
    };
    let metrics = interceptor.metrics.clone();
    let signals = interceptor.signals.clone();
    let calls = Calls::new(RetryPolicy::default(), Some(Arc::new(interceptor)));
    let mut factory = ManagerFactory::new(stores, cluster, calls, options, metrics);
    factory.health_signals = signals;
    Ok(factory)
}

/// Where the limits of a service are configured.
struct LimitKeys {
    host: &'static Setting<i64, Global>,
    all_hosts: &'static Setting<i64, Global>,
    namespace: &'static Setting<i64, Namespace>,
    namespace_all_hosts: &'static Setting<i64, Namespace>,
    dynamic: &'static Setting<DynamicRateLimitingParams, Global>,
}

fn limit_keys(name: ServiceName) -> LimitKeys {
    match name {
        ServiceName::Frontend | ServiceName::InternalFrontend => LimitKeys {
            host: &keys::FRONTEND_PERSISTENCE_MAX_QPS,
            all_hosts: &keys::FRONTEND_PERSISTENCE_GLOBAL_MAX_QPS,
            namespace: &keys::FRONTEND_PERSISTENCE_NAMESPACE_MAX_QPS,
            namespace_all_hosts: &keys::FRONTEND_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS,
            dynamic: &keys::FRONTEND_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS,
        },
        ServiceName::History => LimitKeys {
            host: &keys::HISTORY_PERSISTENCE_MAX_QPS,
            all_hosts: &keys::HISTORY_PERSISTENCE_GLOBAL_MAX_QPS,
            namespace: &keys::HISTORY_PERSISTENCE_NAMESPACE_MAX_QPS,
            namespace_all_hosts: &keys::HISTORY_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS,
            dynamic: &keys::HISTORY_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS,
        },
        ServiceName::Matching => LimitKeys {
            host: &keys::MATCHING_PERSISTENCE_MAX_QPS,
            all_hosts: &keys::MATCHING_PERSISTENCE_GLOBAL_MAX_QPS,
            namespace: &keys::MATCHING_PERSISTENCE_NAMESPACE_MAX_QPS,
            namespace_all_hosts: &keys::MATCHING_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS,
            dynamic: &keys::MATCHING_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS,
        },
        ServiceName::Worker => LimitKeys {
            host: &keys::WORKER_PERSISTENCE_MAX_QPS,
            all_hosts: &keys::WORKER_PERSISTENCE_GLOBAL_MAX_QPS,
            namespace: &keys::WORKER_PERSISTENCE_NAMESPACE_MAX_QPS,
            namespace_all_hosts: &keys::WORKER_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS,
            dynamic: &keys::WORKER_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS,
        },
    }
}

/// Go's `NewPersistenceRateLimitingParams`. Quotas are cut to whole numbers.
fn limits(name: ServiceName, dynamic_config: &Arc<Collection>, members: &Members) -> LimitOptions {
    let keys = limit_keys(name);
    let host = keys.host.get(dynamic_config);
    let all_hosts = keys.all_hosts.get(dynamic_config);
    let count = hosts(members);
    let log = QuotaLogger::new("persistence-host");
    let max_qps = move || {
        let quota = cluster_aware_quota(Some(&count), host.get(), all_hosts.get());
        log.observe("", quota).trunc()
    };

    let namespace = keys.namespace.get(dynamic_config);
    let namespace_all_hosts = keys.namespace_all_hosts.get(dynamic_config);
    let count = hosts(members);
    let log = QuotaLogger::new("persistence-namespace");
    let namespace_max_qps = move |name: &str| {
        let global = namespace_all_hosts.value(name);
        let quota = cluster_aware_quota(Some(&count), namespace.value(name), global);
        log.observe(name, quota).trunc()
    };

    let shard = (name == ServiceName::History).then(|| {
        let limit = keys::HISTORY_PERSISTENCE_PER_SHARD_NAMESPACE_MAX_QPS.get(dynamic_config);
        let limit = move |namespace: &str| limit.value(namespace) as f64;
        Arc::new(limit) as Arc<dyn Fn(&str) -> f64 + Send + Sync>
    });
    let operator_ratio = keys::OPERATOR_RPS_RATIO.get(dynamic_config);
    let burst_ratio = keys::PERSISTENCE_QPS_BURST_RATIO.get(dynamic_config);
    LimitOptions {
        max_qps: Arc::new(max_qps),
        namespace_max_qps: Some(Arc::new(namespace_max_qps)),
        shard_namespace_max_qps: shard,
        operator_ratio: Arc::new(move || operator_ratio.get()),
        burst_ratio: Arc::new(move || burst_ratio.get()),
        dynamic: keys.dynamic.get(dynamic_config),
    }
}
