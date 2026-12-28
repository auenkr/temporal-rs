//! Read-only, single-namespace schedule invariant scanner for disposable SQL.
use super::*;
use crate::services::frontend::StandaloneRegistry;
use std::time::Duration;
use temporal_common::metrics::{CounterDef, Handler, Tag, Unit};
use temporal_config::Persistence;
use temporal_namespace::{Namespace, Registry};
use temporal_persistence_visibility::{
    ManagerConfig, ManagerParams, new_manager,
    query::{ChasmMapper, scheduler_archetype_id},
    store::{ChasmRegistry, SearchAttributeSources},
};
use temporal_persistence_visibility_manager::VisibilityManager;
use temporal_proto::temporal::{
    api::enums::v1::NamespaceState, server::api::visibilityservice::v1::CountChasmExecutionsRequest,
};
use temporal_searchattribute::{NamespaceMapperProvider, SystemProvider};
use temporal_worker::global::{Global, Scanner};
use temporal_workflow::{ActivityContext, Error};

const NAMESPACE: &str = "evals-schedule-unknown";
const QUERY: &str = r#"ScheduleNextActionTime IS NULL AND ScheduleIdleCloseTime IS NULL AND TemporalSchedulePaused = false AND ExecutionStatus = "Running""#;
const COUNT: CounterDef =
    CounterDef::new("schedule_invariants_scanner_unknown_state", "", Unit::None);
const ERRORS: CounterDef = CounterDef::new("schedule_invariants_scanner_errors", "", Unit::None);

fn target(p: &Persistence, name: &str) -> Result<(), String> {
    if name != NAMESPACE
        || !p.secondary_visibility_store.is_empty()
        || p.data_stores.contains_key("")
    {
        return Err(
            "schedule scanner requires the dedicated eval namespace and single visibility store"
                .into(),
        );
    }
    for (key, db) in [
        (&p.default_store, "temporal_scanner_eval"),
        (&p.visibility_store, "temporal_scanner_visibility_eval"),
    ] {
        let store = p.data_stores.get(key).ok_or("missing scanner store")?;
        let sql = store.sql.as_ref().ok_or("scanner requires PostgreSQL")?;
        if store.elasticsearch.is_some()
            || store.cassandra.is_some()
            || store.custom_data_store_config.is_some()
            || sql.plugin_name != "postgres12"
            || sql.database_name != db
            || sql.connect_protocol != "tcp"
            || !sql.connect_attributes.is_empty()
            || sql.password_command.is_some()
            || sql.tls.is_some()
            || !sql
                .connect_addr
                .parse::<std::net::SocketAddrV4>()
                .is_ok_and(|addr| *addr.ip() == std::net::Ipv4Addr::LOCALHOST && addr.port() != 0)
        {
            return Err(
                "schedule scanner requires disposable loopback PostgreSQL without overrides".into(),
            );
        }
    }
    Ok(())
}

struct NoOtherArchetypes;
impl ChasmRegistry for NoOtherArchetypes {
    fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
        None
    }
}

async fn store(
    p: &Persistence,
    config: &Arc<Collection>,
    namespaces: Arc<Registry>,
    metrics: Handler,
) -> Result<Arc<dyn VisibilityManager>, String> {
    let types = Arc::new(SystemProvider);
    let params = ManagerParams {
        attributes: SearchAttributeSources {
            mappers: Arc::new(NamespaceMapperProvider::new(
                None,
                namespaces.clone(),
                types.clone(),
                "",
            )),
            types,
        },
        namespaces,
        metrics,
        custom_store: None,
        chasm: Arc::new(StandaloneRegistry(Arc::new(NoOtherArchetypes))),
    };
    let limits = ManagerConfig {
        max_read_qps: keys::VISIBILITY_PERSISTENCE_MAX_READ_QPS.get(config),
        max_write_qps: keys::VISIBILITY_PERSISTENCE_MAX_WRITE_QPS.get(config),
        operator_rps_ratio: keys::OPERATOR_RPS_RATIO.get(config),
        slow_query_threshold: keys::VISIBILITY_PERSISTENCE_SLOW_QUERY_THRESHOLD.get(config),
        read_from_secondary: keys::ENABLE_READ_FROM_SECONDARY_VISIBILITY.get(config),
        shadow_read: keys::VISIBILITY_ENABLE_SHADOW_READ_MODE.get(config),
        secondary_writing_mode: keys::SECONDARY_VISIBILITY_WRITING_MODE.get(config),
    };
    new_manager(p, &params, &limits)
        .await
        .map_err(|e| e.to_string())
}

struct UnknownState {
    config: Arc<Collection>,
    namespaces: Arc<Registry>,
    cluster: String,
    visibility: Arc<dyn VisibilityManager>,
    limiter: DynamicRateLimiter,
    metrics: Handler,
}

fn eligible(ns: &Namespace, cluster: &str) -> bool {
    ns.name() == NAMESPACE
        && !matches!(
            ns.state(),
            NamespaceState::Deleted | NamespaceState::SoftDeleted
        )
        && ns.is_active_in(cluster)
}

impl UnknownState {
    async fn pass(&self) -> Result<Option<i64>, String> {
        if !self
            .namespaces
            .all()
            .iter()
            .any(|ns| eligible(ns, &self.cluster))
        {
            return Ok(None);
        }
        self.limiter
            .wait_n(1, None)
            .await
            .map_err(|e| e.to_string())?;
        let ns = self
            .namespaces
            .by_name(NAMESPACE)
            .await
            .map_err(|e| e.to_string())?;
        if !eligible(&ns, &self.cluster) {
            return Ok(None);
        }
        let request = CountChasmExecutionsRequest {
            namespace: NAMESPACE.into(),
            namespace_id: ns.id().into(),
            archetype_id: scheduler_archetype_id(),
            query: QUERY.into(),
        };
        let response = self
            .visibility
            .count_chasm_executions(&request)
            .await
            .map_err(|e| e.to_string())?;
        if response.count > 0 {
            COUNT.with(&self.metrics).record(response.count);
        }
        Ok(Some(response.count))
    }

    async fn run(&self, ctx: ActivityContext) -> Result<(), Error> {
        let beats = async {
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                ctx.heartbeat(None);
            }
        };
        let scans = async {
            let options = keys::SCHEDULE_INVARIANTS_SCANNER_OPTIONS.get(&self.config);
            loop {
                let opts = options.get();
                if !opts.visibility_rps.is_finite()
                    || opts.visibility_rps <= 0.0
                    || opts.scan_interval.to_std().is_zero()
                {
                    return Err(Error::application(
                        "invalid scanner timing",
                        "ScannerConfig",
                        false,
                    ));
                }
                if let Err(error) = self.pass().await {
                    tracing::warn!(namespace=NAMESPACE,%error,"schedule-invariants scan failed");
                    ERRORS
                        .with(&self.metrics)
                        .record_with(1, &[Tag::new("sub_scanner", "unknown_state")]);
                }
                tokio::time::sleep(opts.scan_interval.to_std()).await;
            }
        };
        tokio::select! {
            biased;
            ()=ctx.cancel.cancelled()=>Err(Error::canceled(None)),
            ()=beats=>unreachable!(),
            result=scans=>result,
        }
    }
}

pub(super) async fn bind(shared: &Shared, mut global: Global) -> Result<Global, String> {
    let opts = keys::SCHEDULE_INVARIANTS_SCANNER_OPTIONS.get(&shared.dynamic_config);
    if std::env::var("TEMPORAL_WORKER_UNKNOWN_STATE_EVAL").as_deref() != Ok("1")
        || !opts.get().unknown_state_enabled
    {
        return Ok(global);
    }
    let p = &shared.config.persistence;
    target(
        p,
        &std::env::var(GLOBAL_NAMESPACE).map_err(|e| e.to_string())?,
    )?;
    let scan = Arc::new(UnknownState {
        config: shared.dynamic_config.clone(),
        namespaces: shared.namespaces.clone(),
        cluster: shared.cluster.current_cluster_name().into(),
        visibility: store(
            p,
            &shared.dynamic_config,
            shared.namespaces.clone(),
            shared.metrics.clone(),
        )
        .await?,
        limiter: DynamicRateLimiter::outgoing(move || opts.get().visibility_rps),
        metrics: shared.metrics.with_tags(&[
            Tag::new("operation", "ScheduleInvariantsScanner"),
            Tag::new("namespace", NAMESPACE),
        ]),
    });
    global.bind_scanner(Scanner::UnknownState, move |ctx, _| {
        let scan = scan.clone();
        async move { scan.run(ctx).await }
    })?;
    Ok(global)
}

#[cfg(test)]
mod tests;
