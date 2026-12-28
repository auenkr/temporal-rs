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

pub(super) const NAMESPACE: &str = "evals-schedule-unknown";
const QUERY: &str = r#"ScheduleNextActionTime IS NULL AND ScheduleIdleCloseTime IS NULL AND TemporalSchedulePaused = false AND ExecutionStatus = "Running""#;
const COUNT: CounterDef =
    CounterDef::new("schedule_invariants_scanner_unknown_state", "", Unit::None);
const ERRORS: CounterDef = CounterDef::new("schedule_invariants_scanner_errors", "", Unit::None);

pub(super) fn target(p: &Persistence, name: &str) -> Result<(), String> {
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

pub(super) async fn store(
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

struct Invariants {
    clock: Arc<dyn TimeSource>,
    frontend: Arc<dyn WorkflowService>,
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

impl Invariants {
    async fn pass(&self, kind: Kind) -> Result<Option<i64>, String> {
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
        let query = self.query(kind);
        if let Kind::Overdue = kind {
            return self.overdue(ns.id(), query).await.map(Some);
        }
        let request = CountChasmExecutionsRequest {
            namespace: NAMESPACE.into(),
            namespace_id: ns.id().into(),
            archetype_id: scheduler_archetype_id(),
            query,
        };
        let response = self
            .visibility
            .count_chasm_executions(&request)
            .await
            .map_err(|e| e.to_string())?;
        if response.count > 0 {
            kind.counter().with(&self.metrics).record(response.count);
        }
        Ok(Some(response.count))
    }

    async fn run(&self, kind: Kind, ctx: ActivityContext) -> Result<(), Error> {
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
                if let Err(error) = self.pass(kind).await {
                    tracing::warn!(namespace=NAMESPACE,%error,"schedule-invariants scan failed");
                    ERRORS
                        .with(&self.metrics)
                        .record_with(1, &[Tag::new("sub_scanner", kind.label())]);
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
    let flags = opts.get();
    let enabled = [
        (
            Kind::Unknown,
            "TEMPORAL_WORKER_UNKNOWN_STATE_EVAL",
            flags.unknown_state_enabled,
        ),
        (
            Kind::Stuck,
            "TEMPORAL_WORKER_STUCK_OPEN_EVAL",
            flags.stuck_open_enabled,
        ),
        (
            Kind::Overdue,
            "TEMPORAL_WORKER_OVERDUE_EVAL",
            flags.overdue_next_action_time_enabled,
        ),
    ]
    .into_iter()
    .filter_map(|(kind, key, on)| (on && std::env::var(key).as_deref() == Ok("1")).then_some(kind))
    .collect::<Vec<_>>();
    if enabled.is_empty() {
        return Ok(global);
    }
    let p = &shared.config.persistence;
    target(
        p,
        &std::env::var(GLOBAL_NAMESPACE).map_err(|e| e.to_string())?,
    )?;
    let scan = Arc::new(Invariants {
        clock: Arc::new(RealTimeSource),
        frontend: shared.clients.frontend(),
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
    for kind in enabled {
        let scan = scan.clone();
        global.bind_scanner(kind.scanner(), move |ctx, _| {
            let scan = scan.clone();
            async move { scan.run(kind, ctx).await }
        })?;
    }
    Ok(global)
}

use temporal_common::{
    clock::{RealTimeSource, TimeSource, add},
    go::Duration as GoDuration,
    timestamp::from_proto_timestamp,
};
use temporal_proto::temporal::{
    api::workflowservice::v1::{DescribeScheduleRequest, workflow_service_server::WorkflowService},
    server::api::visibilityservice::v1::ListChasmExecutionsRequest,
};

const STUCK: CounterDef = CounterDef::new("schedule_invariants_scanner_stuck_open", "", Unit::None);
const OVERDUE: CounterDef = CounterDef::new(
    "schedule_invariants_scanner_overdue_next_action_time",
    "",
    Unit::None,
);
const STALE: CounterDef = CounterDef::new(
    "schedule_invariants_scanner_overdue_next_action_time_stale_candidate",
    "",
    Unit::None,
);
const CAP: CounterDef = CounterDef::new(
    "schedule_invariants_scanner_overdue_next_action_time_cap_hit",
    "",
    Unit::None,
);

#[derive(Clone, Copy)]
enum Kind {
    Unknown,
    Stuck,
    Overdue,
}
impl Kind {
    fn scanner(self) -> Scanner {
        match self {
            Self::Unknown => Scanner::UnknownState,
            Self::Stuck => Scanner::StuckOpen,
            Self::Overdue => Scanner::OverdueNextAction,
        }
    }
    fn label(self) -> &'static str {
        match self {
            Self::Unknown => "unknown_state",
            Self::Stuck => "stuck_open",
            Self::Overdue => "overdue_next_action_time",
        }
    }
    fn counter(self) -> CounterDef {
        match self {
            Self::Unknown => COUNT,
            Self::Stuck => STUCK,
            Self::Overdue => OVERDUE,
        }
    }
}

impl Invariants {
    fn query(&self, kind: Kind) -> String {
        let options = keys::SCHEDULE_INVARIANTS_SCANNER_OPTIONS
            .get(&self.config)
            .get();
        let (field, buffer) = match kind {
            Kind::Unknown => return QUERY.into(),
            Kind::Stuck => (
                "ScheduleIdleCloseTime",
                GoDuration(
                    GoDuration::from_hours(7 * 24)
                        .0
                        .wrapping_mul(options.stuck_open_idle_time_buffer_multiplier),
                ),
            ),
            Kind::Overdue => (
                "ScheduleNextActionTime",
                options.overdue_next_action_time_tolerance,
            ),
        };
        let threshold = add(self.clock.now(), -buffer);
        let date = threshold.format("%Y-%m-%dT%H:%M:%S");
        let fraction = format!(".{:09}", threshold.timestamp_subsec_nanos());
        let fraction = fraction.trim_end_matches('0').trim_end_matches('.');
        format!(
            r#"{field} < "{date}{fraction}Z" AND TemporalSchedulePaused = false AND ExecutionStatus = "Running""#
        )
    }

    async fn overdue(&self, id: &str, query: String) -> Result<i64, String> {
        let options = keys::SCHEDULE_INVARIANTS_SCANNER_OPTIONS.get(&self.config);
        let cap = options
            .get()
            .overdue_next_action_time_max_checks_per_namespace;
        let mut checked = 0;
        let mut anomalies = 0;
        let mut request = ListChasmExecutionsRequest {
            archetype_id: scheduler_archetype_id(),
            namespace: NAMESPACE.into(),
            namespace_id: id.into(),
            query,
            page_size: 100,
            ..Default::default()
        };
        'pages: loop {
            let page = self
                .visibility
                .list_chasm_executions(&request)
                .await
                .map_err(|e| e.to_string())?;
            for candidate in page.executions {
                if checked >= cap {
                    CAP.with(&self.metrics).record(1);
                    break 'pages;
                }
                checked += 1;
                let schedule_id = candidate.business_id;
                let response = async {
                    self.limiter
                        .wait_n(1, None)
                        .await
                        .map_err(|e| e.to_string())?;
                    self.frontend
                        .describe_schedule(tonic::Request::new(DescribeScheduleRequest {
                            namespace: NAMESPACE.into(),
                            schedule_id: schedule_id.clone(),
                            ..Default::default()
                        }))
                        .await
                        .map(|r| r.into_inner())
                        .map_err(|e| e.to_string())
                }
                .await;
                match response {
                    Ok(desc) => {
                        if desc
                            .schedule
                            .and_then(|s| s.state)
                            .is_some_and(|s| s.paused)
                        {
                            continue;
                        }
                        let threshold = add(
                            self.clock.now(),
                            -options.get().overdue_next_action_time_tolerance,
                        );
                        let overdue = desc.info.is_some_and(|info| {
                            info.future_action_times
                                .iter()
                                .any(|time| from_proto_timestamp(Some(time)) < threshold)
                        });
                        if !overdue {
                            STALE.with(&self.metrics).record(1);
                            continue;
                        }
                    }
                    Err(error) => tracing::warn!(%schedule_id,%error,"DescribeSchedule failed"),
                }
                tracing::warn!(namespace=NAMESPACE,%schedule_id,"schedule expected to fire");
                anomalies += 1;
            }
            if page.next_page_token.is_empty() {
                break;
            }
            request.next_page_token = page.next_page_token;
            self.limiter
                .wait_n(1, None)
                .await
                .map_err(|e| e.to_string())?;
        }
        if anomalies > 0 {
            OVERDUE.with(&self.metrics).record(anomalies);
        }
        Ok(anomalies)
    }
}

#[cfg(test)]
pub(super) mod tests;
