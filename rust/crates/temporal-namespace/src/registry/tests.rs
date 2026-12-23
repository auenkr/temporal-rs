//! The cases of `nsregistry/registry_test.go`. Those of `registry_watch_test.go` do not apply.

use std::{collections::VecDeque, sync::atomic::Ordering::Relaxed};

use temporal_common::metrics::Capture;
use temporal_proto::temporal::{
    api::enums::v1::NamespaceState,
    server::api::persistence::v1::{NamespaceConfig, NamespaceInfo, NamespaceReplicationConfig},
};

use super::*;

/// Serves the listed pages one after the other and then the last refresh again.
#[derive(Default)]
struct FakePersistence {
    pages: Mutex<VecDeque<Result<NamespacePage, ServiceError>>>,
    list_tokens: Mutex<Vec<Vec<u8>>>,
    records: Mutex<Vec<NamespaceRecord>>,
    get_error: Mutex<Option<ServiceError>>,
    lookups: Mutex<Vec<String>>,
    hangs: std::sync::atomic::AtomicBool,
}

impl FakePersistence {
    fn refreshes(refreshes: &[&[&NamespaceRecord]]) -> Arc<Self> {
        let fake = Self::default();
        for records in refreshes {
            fake.push(records, b"");
        }
        Arc::new(fake)
    }

    fn push(&self, records: &[&NamespaceRecord], token: &[u8]) {
        lock(&self.pages).push_back(Ok(NamespacePage {
            namespaces: records.iter().map(|r| (*r).clone()).collect(),
            next_page_token: token.to_vec(),
        }));
    }
}

#[async_trait]
impl NamespacePersistence for FakePersistence {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        lock(&self.lookups).push(lookup.key().to_owned());
        if self.hangs.load(Relaxed) {
            std::future::pending::<()>().await;
        }
        if let Some(error) = lock(&self.get_error).clone() {
            return Err(error);
        }
        lock(&self.records)
            .iter()
            .find(|record| {
                let info = record.namespace.info.as_ref().unwrap();
                match lookup {
                    Lookup::Id(id) => info.id == id,
                    Lookup::Name(name) => info.name == name,
                }
            })
            .cloned()
            .ok_or_else(|| ServiceError::namespace_not_found(lookup.key()))
    }

    async fn list_namespaces(
        &self,
        page_size: i32,
        page_token: Vec<u8>,
    ) -> Result<NamespacePage, ServiceError> {
        assert_eq!(page_size, 1000);
        lock(&self.list_tokens).push(page_token);
        let mut pages = lock(&self.pages);
        if pages.len() > 1 {
            pages.pop_front().unwrap()
        } else {
            pages.front().unwrap().clone()
        }
    }
}

fn record(id: &str, name: &str, active: &str, version: i64) -> NamespaceRecord {
    NamespaceRecord {
        namespace: NamespaceDetail {
            info: Some(NamespaceInfo {
                id: id.into(),
                name: name.into(),
                state: NamespaceState::Registered.into(),
                ..Default::default()
            }),
            config: Some(NamespaceConfig::default()),
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: active.into(),
                clusters: vec!["active".into(), "standby".into()],
                ..Default::default()
            }),
            failover_version: version + 1,
            ..Default::default()
        },
        is_global: true,
        notification_version: version,
    }
}

fn registry(persistence: Arc<FakePersistence>) -> Arc<Registry> {
    registry_with(persistence, false, &Handler::noop())
}

fn registry_with(
    persistence: Arc<FakePersistence>,
    force: bool,
    metrics: &Handler,
) -> Arc<Registry> {
    Registry::new(
        persistence,
        "active",
        Property::fixed(Duration::SECOND),
        Property::fixed(force),
        metrics,
    )
}

/// Records calls as `(name, notification version, deleted)`.
type Calls = Arc<Mutex<Vec<(String, i64, bool)>>>;

fn record_calls(registry: &Registry) -> (Calls, CallbackId) {
    let calls = Calls::default();
    let sink = calls.clone();
    let id = registry.register_callback("test", move |ns, deleted| {
        lock(&sink).push((ns.name().to_owned(), ns.notification_version(), deleted));
    });
    (calls, id)
}

fn take(calls: &Calls) -> Vec<(String, i64, bool)> {
    let mut calls = std::mem::take(&mut *lock(calls));
    calls.sort();
    calls
}

/// Time for one refresh. The clock is paused, so this does not wait.
async fn next_refresh() {
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
}

fn is_not_found(result: Result<Arc<Namespace>, ServiceError>) -> bool {
    matches!(
        result.unwrap_err().kind(),
        ErrorKind::NamespaceNotFound { .. }
    )
}

#[tokio::test(start_paused = true)]
async fn lists_all_pages_and_states() {
    let one = record("1", "one", "active", 0);
    let mut deleted = record("2", "deleted", "standby", 1);
    deleted
        .namespace
        .info
        .as_mut()
        .unwrap()
        .set_state(NamespaceState::Deleted);
    let persistence = Arc::new(FakePersistence::default());
    persistence.push(&[&one], b"token");
    persistence.push(&[&deleted], b"");
    let capture = Arc::new(Capture::default());
    let registry = registry_with(persistence.clone(), false, &capture.handler());
    registry.start().await.unwrap();

    for record in [one, deleted] {
        let want = Namespace::from(record);
        assert_eq!(*registry.by_name(want.name()).await.unwrap(), want);
        assert_eq!(*registry.by_id(want.id()).await.unwrap(), want);
    }
    assert_eq!(*lock(&persistence.list_tokens), [vec![], b"token".to_vec()]);
    assert!(lock(&persistence.lookups).is_empty());
    assert_eq!(registry.all().len(), 2);

    let total = capture.named("total_namespaces");
    assert_eq!(
        total[0].value,
        temporal_common::metrics::RecordedValue::Gauge(2.0)
    );
    assert_eq!(total[0].tags["operation"], "NamespaceCache");
    assert_eq!(capture.named("namespace_registry_refresh_latency").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn calls_back_for_state_changes() {
    let one = record("1", "one", "active", 0);
    let two = record("2", "two", "standby", 1);
    let mut one_new = record("1", "one", "active", 3);
    one_new.namespace.info.as_mut().unwrap().description = "updated".into();
    let two_new = record("2", "two", "active", 2);
    let registry = registry(FakePersistence::refreshes(&[
        &[&one, &two],
        &[&one_new, &two_new],
    ]));
    registry.start().await.unwrap();

    let (calls, id) = record_calls(&registry);
    assert_eq!(
        take(&calls),
        [("one".into(), 0, false), ("two".into(), 1, false)]
    );
    next_refresh().await;
    // The description of the first one is no state.
    assert_eq!(take(&calls), [("two".into(), 2, false)]);
    assert_eq!(registry.by_id("1").await.unwrap().notification_version(), 3);

    registry.unregister_callback(id);
    assert!(lock(&registry.callbacks).by_id.is_empty());
}

#[tokio::test(start_paused = true)]
async fn removes_deleted_namespaces() {
    let one = record("1", "one", "active", 0);
    let two = record("2", "two", "active", 1);
    let persistence = FakePersistence::refreshes(&[&[&one, &two], &[&two]]);
    let registry = registry(persistence.clone());
    registry.start().await.unwrap();
    let (calls, _) = record_calls(&registry);
    take(&calls);
    next_refresh().await;
    assert_eq!(take(&calls), [("one".into(), 0, true)]);

    registry.by_name("two").await.unwrap();
    assert!(lock(&persistence.lookups).is_empty());
    assert!(is_not_found(registry.by_name("one").await));
    assert_eq!(*lock(&persistence.lookups), ["one"]);
}

#[tokio::test(start_paused = true)]
async fn reads_through() {
    let persistence = FakePersistence::refreshes(&[&[]]);
    lock(&persistence.records).push(record("1", "one", "active", 0));
    let registry = registry(persistence.clone());
    registry.start().await.unwrap();
    let (calls, _) = record_calls(&registry);

    assert!(registry.cached(Lookup::Name("one")).is_none());
    assert!(registry.cached(Lookup::Id("1")).is_none());
    assert_eq!(registry.by_name("one").await.unwrap().id(), "1");
    assert!(registry.cached(Lookup::Id("1")).is_some());
    registry.by_id("1").await.unwrap();
    assert_eq!(*lock(&persistence.lookups), ["one"]);

    // Callbacks learn about it with the next refresh.
    assert!(take(&calls).is_empty());
    *lock(&persistence.pages) = VecDeque::new();
    persistence.push(&[&record("1", "one", "active", 0)], b"");
    next_refresh().await;
    assert_eq!(take(&calls), [("one".into(), 0, false)]);
}

#[tokio::test(start_paused = true)]
async fn remembers_missing_namespaces() {
    let persistence = FakePersistence::refreshes(&[&[]]);
    let registry = registry(persistence.clone());
    for _ in 0..3 {
        assert!(is_not_found(registry.by_name("one").await));
    }
    assert_eq!(lock(&persistence.lookups).len(), 1);
    tokio::time::advance(NOT_FOUND_TTL).await;
    assert!(is_not_found(registry.by_name("one").await));
    assert_eq!(lock(&persistence.lookups).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn reports_failed_lookups_and_recovers_at_once() {
    for lookup in [Lookup::Id("1"), Lookup::Name("one")] {
        let persistence = FakePersistence::refreshes(&[&[]]);
        let registry = registry(persistence.clone());
        let get = || async {
            match lookup {
                Lookup::Id(id) => registry.by_id(id).await,
                Lookup::Name(name) => registry.by_name(name).await,
            }
        };
        assert!(is_not_found(get().await));
        tokio::time::advance(NOT_FOUND_TTL).await;

        for error in [
            ServiceError::unavailable("down"),
            ServiceError::internal("broken"),
        ] {
            *lock(&persistence.get_error) = Some(error.clone());
            assert_eq!(get().await.unwrap_err(), error);
        }

        persistence.hangs.store(true, Relaxed);
        let start = Instant::now();
        let error = get().await.unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::Unavailable);
        assert_eq!(start.elapsed(), READTHROUGH_TIMEOUT);

        persistence.hangs.store(false, Relaxed);
        *lock(&persistence.get_error) = None;
        lock(&persistence.records).push(record("1", "one", "active", 0));
        assert_eq!(get().await.unwrap().name(), "one");
    }
}

/// Go's `TestCallbackSeesUpdatedCache`, for refreshes. A callback that ran under a lock of the registry
/// would hang here.
#[tokio::test(start_paused = true)]
async fn callbacks_see_the_updated_cache() {
    let registry = registry(FakePersistence::refreshes(&[
        &[&record("1", "one", "active", 1)],
        &[&record("1", "one", "standby", 2)],
        &[],
    ]));
    // What the cache has during each call: whether the namespace is active here and its version.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (sink, weak) = (seen.clone(), Arc::downgrade(&registry));
    registry.register_callback("test", move |ns, deleted| {
        let cached = weak.upgrade().unwrap().cached(Lookup::Id(ns.id()));
        let cached = cached.map(|ns| (ns.is_active_in("active"), ns.notification_version()));
        lock(&sink).push((deleted, cached));
    });
    registry.start().await.unwrap();
    next_refresh().await;
    next_refresh().await;
    assert_eq!(
        *lock(&seen),
        [
            (false, Some((true, 1))),
            (false, Some((false, 2))),
            (true, None),
        ]
    );
}

/// Matching and history take their own locks in callbacks, and look up namespaces under these locks.
#[tokio::test(start_paused = true)]
async fn holds_no_lock_during_callbacks() {
    let registry = registry(FakePersistence::refreshes(&[
        &[&record("1", "one", "active", 1)],
        &[&record("1", "one", "standby", 2)],
        &[],
    ]));
    registry.start().await.unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (sink, weak) = (calls.clone(), Arc::downgrade(&registry));
    registry.register_callback("test", move |ns, deleted| {
        let registry = weak.upgrade().unwrap();
        let unlocked = registry.maps.try_write().is_ok()
            && registry.callbacks.try_lock().is_ok()
            && registry.not_found.try_lock().is_ok();
        lock(&sink).push((ns.notification_version(), deleted, unlocked));
    });
    // During the registration, for a change and for a removal.
    assert_eq!(*lock(&calls), [(1, false, true)]);
    next_refresh().await;
    next_refresh().await;
    assert_eq!(
        *lock(&calls),
        [(1, false, true), (2, false, true), (2, true, true)]
    );
}

#[tokio::test(start_paused = true)]
async fn follows_renames() {
    let old = record("1", "old", "active", 1);
    let new = record("1", "new", "active", 2);
    let by_refresh = registry(FakePersistence::refreshes(&[&[&old], &[&new]]));
    by_refresh.start().await.unwrap();
    assert_eq!(by_refresh.by_name("old").await.unwrap().id(), "1");
    next_refresh().await;

    let persistence = FakePersistence::refreshes(&[&[&old]]);
    lock(&persistence.records).push(new);
    let by_id = registry(persistence);
    by_id.start().await.unwrap();
    assert_eq!(by_id.refresh_by_id("1").await.unwrap().name(), "new");

    for registry in [by_refresh, by_id] {
        assert_eq!(registry.by_name("new").await.unwrap().id(), "1");
        assert_eq!(registry.by_id("1").await.unwrap().name(), "new");
        assert!(registry.cached(Lookup::Name("old")).is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn refreshes_one_namespace() {
    let persistence = FakePersistence::refreshes(&[&[]]);
    lock(&persistence.records).push(record("1", "one", "active", 1));
    let registry = registry(persistence.clone());
    assert_eq!(registry.by_id("1").await.unwrap().failover_version(), 2);
    lock(&persistence.records)[0] = record("1", "one", "active", 2);
    assert_eq!(registry.by_id("1").await.unwrap().failover_version(), 2);
    assert_eq!(
        registry
            .refresh_by_id("1")
            .await
            .unwrap()
            .failover_version(),
        3
    );
    assert_eq!(registry.by_id("1").await.unwrap().failover_version(), 3);

    // An older version does not replace the cached one.
    lock(&persistence.records)[0] = record("1", "one", "active", 1);
    registry.refresh_by_id("1").await.unwrap();
    assert_eq!(registry.by_id("1").await.unwrap().failover_version(), 3);
}

#[tokio::test(start_paused = true)]
async fn retries_failed_refreshes() {
    let one = record("1", "one", "active", 0);
    let persistence = FakePersistence::refreshes(&[&[]]);
    let unavailable = || Err(ServiceError::unavailable("down"));
    lock(&persistence.pages).extend([unavailable(), unavailable()]);
    persistence.push(&[&one], b"");
    let capture = Arc::new(Capture::default());
    let registry = registry_with(persistence.clone(), false, &capture.handler());
    registry.start().await.unwrap();
    next_refresh().await;
    assert!(registry.all().is_empty());
    next_refresh().await;
    next_refresh().await;
    assert_eq!(registry.all().len(), 1);
    assert_eq!(
        capture.named("namespace_registry_refresh_failures").len(),
        2
    );

    *lock(&persistence.pages) = VecDeque::from([unavailable()]);
    let error = super::Registry::start(&self::registry(persistence)).await;
    assert_eq!(error.unwrap_err().message(), "down");
}

#[tokio::test(start_paused = true)]
async fn stops() {
    let persistence = FakePersistence::refreshes(&[&[]]);
    let registry = registry(persistence.clone());
    registry.start().await.unwrap();
    next_refresh().await;
    registry.stop();
    let count = lock(&persistence.list_tokens).len();
    assert_eq!(count, 2);
    next_refresh().await;
    next_refresh().await;
    assert_eq!(lock(&persistence.list_tokens).len(), count);
}

#[tokio::test]
async fn rejects_empty_keys() {
    let registry = registry(FakePersistence::refreshes(&[&[]]));
    let error = registry.by_name("").await.unwrap_err();
    assert_eq!(error.message(), "Namespace is empty.");
    let error = registry.by_id("").await.unwrap_err();
    assert_eq!(error.message(), "NamespaceID is empty.");
}

#[tokio::test]
async fn reads_search_attributes_from_database_if_forced() {
    for (force, lookups) in [(false, 0), (true, 1)] {
        let mut one = record("1", "one", "active", 0);
        let persistence = FakePersistence::refreshes(&[&[&one]]);
        one.namespace
            .config
            .as_mut()
            .unwrap()
            .custom_search_attribute_aliases
            .insert("Int01".into(), "Age".into());
        lock(&persistence.records).push(one);
        let registry = registry_with(persistence.clone(), force, &Handler::noop());
        registry.start().await.unwrap();
        let mapper = registry.custom_search_attributes_mapper("one").await;
        assert_eq!(mapper.unwrap().field("Age", "one").is_ok(), force);
        assert_eq!(lock(&persistence.lookups).len(), lookups);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_lookups_share_one_read() {
    let persistence = FakePersistence::refreshes(&[&[]]);
    lock(&persistence.records).push(record("1", "one", "active", 0));
    let registry = registry(persistence.clone());
    let tasks: Vec<_> = (0..1000)
        .map(|_| {
            let registry = registry.clone();
            tokio::spawn(async move { registry.by_id("1").await.unwrap().name().to_owned() })
        })
        .collect();
    for task in tasks {
        assert_eq!(task.await.unwrap(), "one");
    }
    assert_eq!(lock(&persistence.lookups).len(), 1);
}
