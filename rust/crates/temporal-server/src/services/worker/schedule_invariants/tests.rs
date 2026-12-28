use super::*;
use temporal_common::error::ServiceError;
use temporal_config::{DataStore, Sql};
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord};
use temporal_proto::temporal::server::api::persistence::v1::{
    NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
};

const ID: &str = "11111111-1111-4111-8111-111111111111";

pub(in crate::services::worker) fn fixture() -> Persistence {
    let mut p = Persistence {
        default_store: "default".into(),
        visibility_store: "visibility".into(),
        ..Default::default()
    };
    for (key, db) in [
        ("default", "temporal_scanner_eval"),
        ("visibility", "temporal_scanner_visibility_eval"),
    ] {
        p.data_stores.insert(
            key.into(),
            DataStore {
                sql: Some(Sql {
                    plugin_name: "postgres12".into(),
                    user: "temporal".into(),
                    password: "temporal".into(),
                    database_name: db.into(),
                    connect_protocol: "tcp".into(),
                    connect_addr: "127.0.0.1:5432".into(),
                    max_conns: 2,
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
    }
    p
}

#[test]
fn rejects_other_stores() {
    let p = fixture();
    assert!(target(&p, NAMESPACE).is_ok());
    assert!(target(&p, "temporal-system").is_err());
    for key in ["default", "visibility"] {
        for case in 0..5 {
            let mut bad = fixture();
            let sql = bad.data_stores.get_mut(key).unwrap().sql.as_mut().unwrap();
            match case {
                0 => sql.connect_addr = "192.0.2.1:5432".into(),
                1 => sql.database_name = "temporal".into(),
                2 => sql.connect_addr = "127.0.0.1:0".into(),
                3 => sql.plugin_name = "mysql8".into(),
                _ => {
                    sql.connect_attributes
                        .insert("host".into(), "remote".into());
                }
            }
            assert!(target(&bad, NAMESPACE).is_err());
        }
    }
    let mut dual = fixture();
    dual.secondary_visibility_store = "other".into();
    assert!(target(&dual, NAMESPACE).is_err());
}

fn record(state: NamespaceState) -> NamespaceRecord {
    NamespaceRecord {
        namespace: NamespaceDetail {
            info: Some(NamespaceInfo {
                id: ID.into(),
                name: NAMESPACE.into(),
                state: state.into(),
                ..Default::default()
            }),
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: "active".into(),
                clusters: vec!["active".into(), "other".into()],
                ..Default::default()
            }),
            ..Default::default()
        },
        is_global: true,
        notification_version: 1,
    }
}

#[test]
fn skips_inactive_and_deleted() {
    for state in [
        NamespaceState::Deleted,
        NamespaceState::SoftDeleted,
        NamespaceState::Registered,
    ] {
        let ns = Namespace::new(record(state).namespace, true, 1);
        assert_eq!(eligible(&ns, "active"), state == NamespaceState::Registered);
        assert!(!eligible(&ns, "other"));
    }
    assert!(eligible(
        &Namespace::new(record(NamespaceState::Registered).namespace, false, 1),
        "other"
    ));
}

struct Inventory;
#[async_trait]
impl NamespacePersistence for Inventory {
    async fn get_namespace(&self, _: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        Ok(record(NamespaceState::Registered))
    }
    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        Ok(NamespacePage {
            namespaces: vec![record(NamespaceState::Registered)],
            ..Default::default()
        })
    }
}

#[tokio::test]
#[ignore = "disposable Actions PostgreSQL and pinned Go oracle"]
async fn read_only_count() {
    let p = fixture();
    target(&p, NAMESPACE).unwrap();
    let config = Collection::noop();
    assert!(
        !keys::SCHEDULE_INVARIANTS_SCANNER_OPTIONS
            .get(&config)
            .get()
            .unknown_state_enabled
    );
    let metrics = Handler::noop();
    let namespaces = Registry::new(
        Arc::new(Inventory),
        "active",
        keys::NAMESPACE_CACHE_REFRESH_INTERVAL.get(&config),
        keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ.get(&config),
        &metrics,
    );
    namespaces.start().await.unwrap();
    let visibility = store(&p, &config, namespaces.clone(), metrics.clone())
        .await
        .unwrap();
    let capture = Arc::new(temporal_common::metrics::Capture::default());
    let clock = temporal_common::clock::EventTimeSource::new();
    clock.update("2026-08-21T12:00:00Z".parse().unwrap());
    let frontend = Arc::new(Descriptions::default());
    let mut scan = Invariants {
        clock: Arc::new(clock),
        frontend: frontend.clone(),
        config,
        namespaces,
        cluster: "active".into(),
        visibility,
        metrics: capture.handler(),
        limiter: DynamicRateLimiter::outgoing(|| 100.0),
    };
    let oracle = std::fs::read_to_string(std::env::var("SCAN_ORACLE").unwrap()).unwrap();
    let count = scan.pass(Kind::Unknown).await.unwrap().unwrap();
    assert_eq!(count, 2);
    assert_eq!(
        oracle,
        format!(
            "{}\n{}\n{}\n{}\n{}",
            scheduler_archetype_id(),
            NAMESPACE,
            ID,
            QUERY,
            count
        )
    );
    let cancel = CancellationToken::new();
    let (send, mut recv) = tokio::sync::watch::channel(None);
    let ctx = ActivityContext {
        cancel: cancel.clone(),
        heartbeat: Some(send),
        info: temporal_workflow::ActivityInfo {
            activity_id: "5".into(),
            activity_type: Scanner::UnknownState.spec().activity.into(),
            attempt: 1,
            namespace: NAMESPACE.into(),
            task_queue: Scanner::UnknownState.spec().queue.into(),
            workflow_type: Scanner::UnknownState.spec().workflow.into(),
            workflow_execution: Default::default(),
            scheduled_time: Default::default(),
            started_time: Default::default(),
            deadline: Default::default(),
            heartbeat_timeout: temporal_workflow::Duration::from_secs(30),
            is_local: false,
            heartbeat_details: None,
        },
    };
    let stop = async {
        recv.changed().await.unwrap();
        cancel.cancel();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(25), async {
        tokio::join!(scan.run(Kind::Unknown, ctx), stop)
    })
    .await
    .unwrap();
    assert!(result.unwrap_err().is_canceled());
    let records = capture.named(COUNT.name());
    assert_eq!(records.len(), 2);
    assert!(
        records
            .iter()
            .all(|r| r.value == temporal_common::metrics::RecordedValue::Counter(2))
    );
    assert!(capture.named(ERRORS.name()).is_empty());
    assert_eq!(scan.pass(Kind::Stuck).await.unwrap(), Some(1));
    assert_eq!(scan.pass(Kind::Overdue).await.unwrap(), Some(96));
    let extra =
        std::fs::read_to_string(format!("{}.more", std::env::var("SCAN_ORACLE").unwrap())).unwrap();
    let ids = frontend.0.lock().unwrap().join(",");
    assert_eq!(
        extra,
        format!(
            "{}\n{}\n{}",
            scan.query(Kind::Stuck),
            scan.query(Kind::Overdue),
            ids
        )
    );
    for (metric, total) in [(STUCK, 1), (OVERDUE, 96), (CAP, 1), (STALE, 3)] {
        let sum: i64 = capture
            .named(metric.name())
            .iter()
            .map(|row| match row.value {
                temporal_common::metrics::RecordedValue::Counter(n) => n,
                _ => panic!(),
            })
            .sum();
        assert_eq!(sum, total, "{}", metric.name());
    }
    scan.cluster = "other".into();
    assert_eq!(scan.pass(Kind::Unknown).await.unwrap(), None);
    scan.namespaces.stop();
    scan.visibility.close().await;
    println!("Go and Rust matched {oracle}");
}

#[derive(Default)]
struct Descriptions(std::sync::Mutex<Vec<String>>);

use temporal_proto::temporal::api::{
    schedule::v1::{Schedule, ScheduleInfo, ScheduleState},
    workflowservice::v1::DescribeScheduleResponse,
};
#[tonic::async_trait]
impl WorkflowService for Descriptions {
    async fn describe_schedule(
        &self,
        r: tonic::Request<DescribeScheduleRequest>,
    ) -> Result<tonic::Response<DescribeScheduleResponse>, tonic::Status> {
        let req = r.into_inner();
        assert_eq!(req.namespace, NAMESPACE);
        self.0.lock().unwrap().push(req.schedule_id.clone());
        let times = match req.schedule_id.as_str() {
            "schedule-109" | "schedule-105" => vec![],
            "schedule-108" => vec!["2026-08-21T13:00:00Z"],
            "schedule-107" => vec!["2026-08-21T11:50:00Z"],
            "schedule-106" => return Err(tonic::Status::unavailable("fixture")),
            _ => vec!["2026-08-21T13:00:00Z", "2026-08-21T10:00:00Z"],
        };
        Ok(tonic::Response::new(DescribeScheduleResponse {
            schedule: Some(Schedule {
                state: Some(ScheduleState {
                    paused: req.schedule_id == "schedule-109",
                    ..Default::default()
                }),
                ..Default::default()
            }),
            info: Some(ScheduleInfo {
                future_action_times: times
                    .into_iter()
                    .map(|s| temporal_common::timestamp::to_proto_timestamp(s.parse().unwrap()))
                    .collect(),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
}
