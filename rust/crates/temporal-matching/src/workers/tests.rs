use temporal_common::metrics::Capture;
use temporal_dynamicconfig::MemoryClient;
use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentVersion;
use temporal_proto::temporal::api::worker::v1::{PluginInfo, WorkerHostInfo, WorkerPollerInfo};

use super::*;
use crate::clock::EventTimeSource;

struct Fixture {
    workers: Workers,
    time: Arc<EventTimeSource>,
    metrics: Arc<Capture>,
    settings: Arc<MemoryClient>,
}

fn fixture() -> Fixture {
    let settings = MemoryClient::new();
    let config = Collection::new(settings.clone());
    let time = Arc::new(EventTimeSource::default());
    let metrics = Arc::new(Capture::default());
    Fixture {
        workers: Workers::new(&config, metrics.handler(), time.clone()),
        time,
        metrics,
        settings,
    }
}

fn worker(key: &str) -> WorkerHeartbeat {
    WorkerHeartbeat {
        worker_instance_key: key.into(),
        task_queue: "orders".into(),
        status: WorkerStatus::Running.into(),
        ..Default::default()
    }
}

impl Fixture {
    fn beat(&self, namespace: &str, workers: &[WorkerHeartbeat]) {
        self.workers
            .record_heartbeats(namespace, namespace, None, workers.to_vec());
    }

    fn keys(&self, namespace: &str, params: &ListParams) -> Vec<String> {
        let page = self.workers.list(namespace, params).unwrap();
        let mut keys: Vec<_> = page
            .workers
            .iter()
            .map(|w| w.worker_instance_key.clone())
            .collect();
        keys.sort();
        keys
    }
}

#[test]
fn keeps_the_last_heartbeat_until_shutdown() {
    let f = fixture();
    assert_eq!(
        f.workers.describe("ns", "a").unwrap_err().message(),
        Error::namespace_not_found("ns").message()
    );
    f.beat("ns", &[worker("a"), worker("b")]);
    let changed = WorkerHeartbeat {
        sdk_name: "go".into(),
        ..worker("a")
    };
    f.beat("ns", &[changed]);
    assert_eq!(f.workers.describe("ns", "a").unwrap().sdk_name, "go");
    assert_eq!(f.workers.count("ns", "", false).unwrap(), 2);
    assert_eq!(f.workers.count("other", "", false).unwrap(), 0);
    let shutdown = WorkerHeartbeat {
        status: WorkerStatus::Shutdown.into(),
        ..worker("a")
    };
    f.beat("ns", &[shutdown.clone(), shutdown, worker("b")]);
    let error = f.workers.describe("ns", "a").unwrap_err();
    assert_eq!(error.message(), "Worker a not found");
    assert_eq!(f.workers.count("ns", "", false).unwrap(), 1);
    assert_eq!(f.workers.total.load(Ordering::Relaxed), 1);
}

#[test]
fn hides_system_workers() {
    let f = fixture();
    let system = WorkerHeartbeat {
        task_queue: "temporal-sys-batcher".into(),
        ..worker("system")
    };
    f.beat("ns", &[worker("user"), system.clone()]);
    let all = ListParams {
        include_system_workers: true,
        ..Default::default()
    };
    assert_eq!(f.keys("ns", &ListParams::default()), ["user"]);
    assert_eq!(f.keys("ns", &all), ["system", "user"]);
    // A known caller decides, whatever the task queue.
    let principal = |kind: &str| Principal {
        r#type: kind.into(),
        ..Default::default()
    };
    f.workers
        .record_heartbeats("ns", "ns", Some(&principal("jwt")), vec![system]);
    f.workers.record_heartbeats(
        "ns",
        "ns",
        Some(&principal("temporal")),
        vec![worker("user")],
    );
    assert_eq!(f.keys("ns", &ListParams::default()), ["system"]);
}

#[test]
fn pages_are_ordered_by_key() {
    let f = fixture();
    f.beat("ns", &["c", "a", "d", "b"].map(worker));
    let mut params = ListParams {
        page_size: 3,
        ..Default::default()
    };
    let page = f.workers.list("ns", &params).unwrap();
    assert_eq!(page.next_page_token, br#"{"l":"c"}"#);
    assert_eq!(page.workers[0].worker_instance_key, "a");
    params.next_page_token = page.next_page_token;
    assert_eq!(f.keys("ns", &params), ["d"]);
    assert!(
        f.workers
            .list("ns", &params)
            .unwrap()
            .next_page_token
            .is_empty()
    );
    params.next_page_token = br#"{"l":"d"}"#.to_vec();
    assert!(f.keys("ns", &params).is_empty());
    params.next_page_token = br#"{"L":"a","l":"b","l":null}"#.to_vec();
    assert_eq!(f.keys("ns", &params), ["c", "d"]);
    params.next_page_token = br#"{"l":"a","L":"c"}"#.to_vec();
    assert_eq!(f.keys("ns", &params), ["d"]);
    for invalid in [&b"x"[..], b"[]", br#"{"l":1}"#, br#"{"l":1,"l":"a"}"#] {
        params.next_page_token = invalid.to_vec();
        let error = f.workers.list("ns", &params).unwrap_err();
        assert_eq!(error.message(), "invalid next_page_token");
        // Without workers the token is not read.
        assert!(f.keys("other", &params).is_empty());
    }
}

#[test]
fn evicts_expired_workers_and_then_the_oldest() {
    let f = fixture();
    let _guards = [
        f.settings
            .override_setting(&keys::MATCHING_WORKER_REGISTRY_ENTRY_TTL, Duration(100)),
        f.settings
            .override_setting(&keys::MATCHING_WORKER_REGISTRY_MIN_EVICT_AGE, Duration(10)),
    ];
    let _max = f
        .settings
        .override_setting(&keys::MATCHING_WORKER_REGISTRY_MAX_ENTRIES, 1);
    f.beat("ns", &[worker("a"), worker("b")]);
    f.time.advance(Duration(50));
    f.beat("ns", &[worker("a")]);
    f.beat("other", &[worker("c")]);
    f.time.advance(Duration(51));
    let expired = f.workers.evict();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].namespace_id, "ns");
    assert_eq!(expired[0].heartbeat.worker_instance_key, "b");
    // One of the other two had to go, too.
    assert_eq!(f.workers.total.load(Ordering::Relaxed), 1);

    f.beat("new", &[worker("d"), worker("e")]);
    f.time.advance(Duration(10));
    f.workers.evict();
    // Those are too young.
    assert_eq!(f.workers.count("new", "", false).unwrap(), 2);
    let blocked = f.metrics.named("worker_registry_eviction_blocked_by_age");
    let values: Vec<_> = blocked.into_iter().map(|r| r.value).collect();
    use temporal_common::metrics::RecordedValue::Gauge;
    assert_eq!(values, [Gauge(0.0), Gauge(1.0)]);
}

#[test]
fn queries() {
    let time = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
    let full = WorkerHeartbeat {
        worker_identity: "me".into(),
        host_info: Some(WorkerHostInfo {
            host_name: "host".into(),
            ..Default::default()
        }),
        deployment_version: Some(WorkerDeploymentVersion {
            deployment_name: "shop".into(),
            build_id: "v1".into(),
        }),
        // 2023-10-26T14:00:00Z
        start_time: time(1_698_328_800),
        ..worker("key")
    };
    let matches = |query: &str| Query::parse(query).unwrap().matches(&full);
    for query in [
        "",
        "WorkerInstanceKey = 'key' and WorkerIdentity = 'me' and HostName = 'host'",
        "(TaskQueue = 'x' or DeploymentName = 'shop') and BuildId != 'v2'",
        "TaskQueue starts_with 'ord' and TaskQueue not starts_with 'x'",
        "WorkerStatus = 'Running' and Status = 'Running'",
        "SdkName is null and SdkVersion is null and BuildId is not null",
        "StartTime = '2023-10-26T14:00:00Z' and StartTime >= '2023-10-26T14:00:00Z'",
        "StartTime > '2023-10-26T13:00:00Z' and StartTime < '2023-10-26T15:00:00Z'",
        "StartTime between '2023-10-26T14:00:00Z' and '2023-10-26T15:00:00Z'",
        "StartTime not between '2023-10-26T15:00:00Z' and '2023-10-26T16:00:00Z'",
        "StartTime > 1000 and StartTime is not null",
        "HeartbeatTime is null and HeartbeatTime = 0 and HeartbeatTime < 1",
        "TaskQueue = 'orders' or Unknown = 'x'",
    ] {
        assert!(matches(query), "{query}");
    }
    for query in [
        "TaskQueue = 'x'",
        "taskqueue = 'orders'",
        "TaskQueue = ''",
        "TaskQueue > 'a'",
        "TaskQueue = orders",
        "Unknown = 'x' or TaskQueue = 'orders'",
        "not TaskQueue = 'x'",
        "TaskQueue is true",
        "StartTime = 'yesterday'",
        "HeartbeatTime not between 1 and 2",
    ] {
        assert!(!matches(query), "{query}");
    }
    let error = |query: &str| Query::parse(query).err().unwrap();
    assert_eq!(
        error(" WHERE a = 'b'").message(),
        "invalid filter: WHERE a = 'b'"
    );
    assert_eq!(
        error("a = 'b' limit 1").message(),
        "operation is not supported: 'limit' clause"
    );
    for query in [" ", "a = "] {
        assert!(error(query).message().starts_with("malformed query: "));
    }
}

#[test]
fn heartbeats_are_counted_per_task_type() {
    let f = fixture();
    let _guards = [
        f.settings
            .override_setting(&keys::MATCHING_ENABLE_WORKER_PLUGIN_METRICS, true),
        f.settings
            .override_setting(&keys::MATCHING_ENABLE_POLLER_AUTOSCALING_METRICS, true),
    ];
    let polling = WorkerHeartbeat {
        plugins: vec![PluginInfo {
            name: "tracing".into(),
            ..Default::default()
        }],
        workflow_poller_info: Some(WorkerPollerInfo {
            is_autoscaling: true,
            ..Default::default()
        }),
        activity_poller_info: Some(WorkerPollerInfo::default()),
        ..worker("a")
    };
    f.beat("ns", &[polling.clone(), polling]);
    let count = |name| f.metrics.named(name).len();
    assert_eq!(count("worker_heartbeat_count"), 4);
    assert_eq!(count("poller_autoscaling_heartbeat_count"), 2);
    assert_eq!(count("worker_plugin_name"), 1);
    let first = &f.metrics.named("worker_heartbeat_count")[0];
    let tags = ["namespace", "taskqueue", "task_type"].map(|tag| first.tags[tag].as_str());
    assert_eq!(tags, ["ns", "orders", "Workflow"]);
}
