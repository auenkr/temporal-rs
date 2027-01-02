use std::{num::NonZeroUsize, sync::Arc};

use async_trait::async_trait;
use temporal_common::{go::Duration, metrics::Handler};
use temporal_config::{CustomDatastore, DataStore, Persistence};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, keys};
use temporal_persistence::{
    PersistenceError, Result,
    sql::{self, DbKind},
};
use temporal_persistence_visibility_manager::VisibilityManager;

use crate::{
    DualManager, Manager,
    elasticsearch::Debts,
    sql::SqlStore,
    store::{ChasmRegistry, Namespaces, SearchAttributeSources, Store},
};

/// Creates the store for a `customDatastore` in the configuration.
#[async_trait]
pub trait CustomStoreFactory: Send + Sync {
    async fn new_store(
        &self,
        config: &CustomDatastore,
        attributes: SearchAttributeSources,
        metrics: Handler,
    ) -> Result<Arc<dyn Store>>;
}

#[derive(Clone)]
pub struct ManagerConfig {
    pub max_read_qps: Property<i64, Global>,
    pub max_write_qps: Property<i64, Global>,
    pub operator_rps_ratio: Property<f64, Global>,
    pub slow_query_threshold: Property<Duration, Global>,
    pub read_from_secondary: Property<bool, Namespace>,
    pub shadow_read: Property<bool, Global>,
    pub secondary_writing_mode: Property<String, Global>,
}

#[derive(Clone)]
pub struct ManagerParams {
    pub attributes: SearchAttributeSources,
    pub namespaces: Arc<dyn Namespaces>,
    pub chasm: Arc<dyn ChasmRegistry>,
    pub custom_store: Option<Arc<dyn CustomStoreFactory>>,
    /// Only in History, which is the only writer.
    pub executions: Option<Arc<dyn crate::elasticsearch::Executions>>,
    pub metrics: Handler,
}

/// The manager for the visibility stores in the configuration of the server.
pub async fn new_manager(
    persistence: &Persistence,
    params: &ManagerParams,
    config: &ManagerConfig,
) -> Result<Arc<dyn VisibilityManager>> {
    let defaults = Collection::noop();
    new_manager_with_dynamic_config(persistence, params, config, &defaults).await
}

/// Use the service's dynamic processor settings for Elasticsearch.
pub async fn new_manager_with_dynamic_config(
    persistence: &Persistence,
    params: &ManagerParams,
    config: &ManagerConfig,
    dynamic: &Arc<Collection>,
) -> Result<Arc<dyn VisibilityManager>> {
    let primary_store = persistence.visibility_store_config();
    let Some(primary) = manager_for(&primary_store, params, config, dynamic, None).await? else {
        return Err(PersistenceError::Internal(
            "invalid config: visibility store must be configured".into(),
        ));
    };
    let secondary = persistence.secondary_visibility_store_config();
    let executions = params.executions.clone();
    let executions = executions.filter(|_| secondary.elasticsearch.is_some());
    let debts = executions.as_ref().map(|_| Arc::<Debts>::default());
    let secondary = manager_for(&secondary, params, config, dynamic, debts.clone()).await?;
    let Some(secondary) = secondary else {
        return Ok(primary);
    };
    let dual = DualManager::new(
        primary,
        secondary,
        config.read_from_secondary.clone(),
        config.secondary_writing_mode.clone(),
        config.shadow_read.clone(),
    );
    Ok(Arc::new(match debts.zip(executions) {
        Some((debts, executions)) => dual.with_recovery(debts, executions),
        None => dual,
    }))
}

// Reject unsupported transport settings before opening connections.
async fn elasticsearch_manager(
    es: &temporal_config::elasticsearch::Config,
    config: &Arc<temporal_dynamicconfig::Collection>,
    params: &ManagerParams,
    limits: &ManagerConfig,
    debts: Option<Arc<Debts>>,
) -> std::result::Result<Arc<dyn VisibilityManager>, String> {
    use crate::elasticsearch::{BulkProcessor, ProcessorConfig, new_workflow_manager};
    let http = elasticsearch_transport(es)?;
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
    )
    .with_executions(params.executions.clone())
    .with_debts(debts);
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

/// The client for the endpoints, credentials and certificates in the configuration.
pub fn elasticsearch_transport(
    es: &temporal_config::elasticsearch::Config,
) -> std::result::Result<crate::elasticsearch::HttpBulkTransport, String> {
    use crate::elasticsearch::HttpBulkTransport;
    es.validate().map_err(|e| e.to_string())?;
    if es.aws_request_signing.enabled || es.enable_sniff || es.enable_healthcheck {
        return Err("unsupported Elasticsearch transport settings".into());
    }
    // The Go client uses url only when urls is empty.
    let (first, rest) = es.urls.split_first().unwrap_or((&es.url, &[]));
    let parse =
        |url: &temporal_config::elasticsearch::Url| -> std::result::Result<reqwest::Url, String> {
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
                return Err("invalid Elasticsearch endpoint".into());
            }
            let mut endpoint = reqwest::Url::parse(&format!("{}://{}", url.scheme, url.host))
                .map_err(|_| "invalid Elasticsearch host")?;
            endpoint.set_path(&url.path);
            Ok(endpoint)
        };
    let transport=|settings:&temporal_config::elasticsearch::Url| -> std::result::Result<(reqwest::Client,reqwest::Url),String> {
    let mut url=parse(settings)?;
    let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
    if let Some(tls) = es.tls.as_ref().filter(|tls| tls.enabled) {
        use base64::{Engine, engine::general_purpose::STANDARD};
        // reqwest uses the URL host for SNI and verification. For a DNS
        // override on literal IP endpoints pin that name to the original IP
        // and preserve each explicit port. Never resolve the override via DNS.
        if url.scheme()!="https" {return Err("Elasticsearch TLS requires HTTPS".into());}
        let name=tls.server_name.as_str();
        if !name.is_empty() && url.host_str()!=Some(name) {
            let ip = url
                .host_str()
                .unwrap_or_default()
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .map_err(|_| "Elasticsearch serverName override requires IP endpoints")?;
            if name.parse::<std::net::IpAddr>().is_ok()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
            {
                return Err(
                    "Elasticsearch serverName requires a DNS name".into(),
                );
            }
            url.set_host(Some(name))
                .map_err(|_| "invalid Elasticsearch serverName")?;
            if !url
                .domain()
                .is_some_and(|domain| domain.eq_ignore_ascii_case(name))
            {
                return Err("invalid Elasticsearch serverName".into());
            }
            builder = builder.no_proxy().resolve(
                &tls.server_name.to_ascii_lowercase(),
                std::net::SocketAddr::new(ip, 443),
            );
        }
        let material = |kind: &str,
                        file: &str,
                        data: &str|
         -> std::result::Result<Option<Vec<u8>>, String> {
            match (file.is_empty(), data.is_empty()) {
                (true, true) => Ok(None),
                (false, false) => Err(format!("configure only one Elasticsearch {kind} source")),
                (false, true) => std::fs::read(file)
                    .map(Some)
                    .map_err(|e| format!("reading Elasticsearch {kind}: {e}")),
                (true, false) => STANDARD
                    .decode(data)
                    .map(Some)
                    .map_err(|_| format!("invalid Elasticsearch {kind} base64")),
            }
        };
        let cert = material("certificate", &tls.cert_file, &tls.cert_data)?;
        let key = material("key", &tls.key_file, &tls.key_data)?;
        match (cert, key) {
            (None, None) => {}
            (Some(mut pem), Some(key)) => {
                pem.push(b'\n');
                pem.extend(key);
                let identity = reqwest::Identity::from_pem(&pem)
                    .map_err(|_| "invalid Elasticsearch client identity")?;
                builder = builder.identity(identity);
            }
            _ => {
                return Err(
                    "Elasticsearch client certificate and key must be configured together".into(),
                );
            }
        }
        let pem = material("CA", &tls.ca_file, &tls.ca_data)?;
        // Keep certificate and hostname checks enabled even when omitted in YAML.
        if let Some(pem) = pem {
            let roots = reqwest::Certificate::from_pem_bundle(&pem)
                .map_err(|_| "invalid Elasticsearch CA bundle")?;
            if roots.is_empty() {
                return Err("empty Elasticsearch CA bundle".into());
            }
            builder = builder.tls_certs_only(roots);
        }
    }
    let client = builder.build().map_err(|e| e.to_string())?;
    Ok((client,url))
    };
    let endpoint = transport(first)?;
    let others = rest
        .iter()
        .map(transport)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(
        HttpBulkTransport::with_clients(endpoint, others, !es.disable_gzip)
            .basic_auth(es.username.clone(), es.password.clone()),
    )
}

async fn manager_for(
    store: &DataStore,
    params: &ManagerParams,
    config: &ManagerConfig,
    dynamic: &Arc<Collection>,
    debts: Option<Arc<Debts>>,
) -> Result<Option<Arc<dyn VisibilityManager>>> {
    if let Some(es) = &store.elasticsearch {
        if store.sql.is_some()
            || store.cassandra.is_some()
            || store.custom_data_store_config.is_some()
        {
            return Err(PersistenceError::Internal(
                "ambiguous Elasticsearch visibility datastore".into(),
            ));
        }
        return elasticsearch_manager(es, dynamic, params, config, debts)
            .await
            .map(Some)
            .map_err(PersistenceError::Internal);
    }
    let (attributes, metrics) = (params.attributes.clone(), params.metrics.clone());
    let store: Arc<dyn Store> = if let Some(sql) = &store.sql {
        let db = sql::connect_with_metrics(DbKind::Visibility, sql, &metrics).await?;
        Arc::new(SqlStore::new(db, attributes, metrics))
    } else if let Some(custom) = &store.custom_data_store_config {
        let Some(factory) = &params.custom_store else {
            return Err(PersistenceError::Internal(
                "custom visibility store factory must be defined".into(),
            ));
        };
        factory.new_store(custom, attributes, metrics).await?
    } else {
        return Ok(None);
    };
    tracing::info!(
        visibility_plugin_name = store.name(),
        visibility_index_name = store.index_name(),
        "creating new visibility manager"
    );
    Ok(Some(Arc::new(Manager::new(store, params, config))))
}

/// Whether search attributes can have lists of values that are not keyword lists. SQL databases do
/// not support that, for others `allow_list` decides.
pub fn allow_list_for_validation(
    store_names: &[String],
    allow_list: Property<bool, Namespace>,
) -> Property<bool, Namespace> {
    match store_names.first().map(String::as_str) {
        None | Some("mysql8" | "postgres12" | "postgres12_pgx" | "sqlite") => {
            Property::fixed(false)
        }
        Some(_) => allow_list,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_does_not_allow_lists() {
        let allowed = |names: &[&str]| {
            let names: Vec<_> = names.iter().map(|&name| name.to_owned()).collect();
            allow_list_for_validation(&names, Property::fixed(true)).value("ns")
        };
        assert!(!allowed(&[]));
        assert!(!allowed(&["sqlite", "elasticsearch"]));
        assert!(allowed(&["elasticsearch", "sqlite"]));
    }
}
