//! Ported from `user_data_manager_test.go`.

use std::collections::VecDeque;
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use temporal_common::headers::{caller_type, current_caller};
use temporal_common::tqid::TaskQueueFamily;
use temporal_dynamicconfig::{Collection, MemoryClient, keys};
use tokio::sync::Semaphore;
use tokio::time::timeout;

use super::*;
use crate::testing::{self, TokioTime};
use crate::version_sets::tests::initial_data;
use crate::{call, hlc};

const WORKFLOW: TaskQueueType = TaskQueueType::Workflow;
const ACTIVITY: TaskQueueType = TaskQueueType::Activity;

fn user_data(sets: usize) -> TaskQueueUserData {
    let clock = hlc::zero(1);
    TaskQueueUserData {
        clock: Some(clock),
        versioning_data: Some(initial_data(sets, clock)),
        ..Default::default()
    }
}

fn versioned(version: i64) -> VersionedTaskQueueUserData {
    VersionedTaskQueueUserData {
        data: Some(user_data(version as usize)),
        version,
    }
}

fn family(namespace_id: &str) -> TaskQueueFamily {
    TaskQueueFamily::unchecked(namespace_id, "tq")
}

fn partition(task_type: TaskQueueType, id: i64) -> Partition {
    family("local").task_queue(task_type).normal_partition(id)
}

#[derive(Default)]
struct FakeStore {
    data: Mutex<Option<VersionedTaskQueueUserData>>,
    error: Mutex<Option<Error>>,
    reads: AtomicUsize,
    task_queues_by_build_id: AtomicUsize,
}

impl FakeStore {
    fn set(&self, data: VersionedTaskQueueUserData) {
        *lock(&self.data) = Some(data);
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl UserDataStore for FakeStore {
    async fn get_user_data(
        &self,
        namespace_id: &str,
        task_queue: &str,
    ) -> Result<Option<VersionedTaskQueueUserData>> {
        assert!(!namespace_id.is_empty());
        assert_eq!(task_queue, "tq");
        self.reads.fetch_add(1, Ordering::SeqCst);
        match &*lock(&self.error) {
            Some(error) => Err(error.clone()),
            None => Ok(lock(&self.data).clone()),
        }
    }

    async fn count_task_queues_by_build_id(&self, _: &str, _: &str) -> Result<i64> {
        Ok(self.task_queues_by_build_id.load(Ordering::SeqCst) as i64)
    }
}

/// Answers with prepared replies, and does not answer once they are used up. Updates go to a store.
#[derive(Default)]
struct FakeClient {
    replies: Mutex<VecDeque<Result<GetTaskQueueUserDataResponse>>>,
    /// Repeated once the others are used up.
    last_reply: Option<GetTaskQueueUserDataResponse>,
    requests: Mutex<Vec<(Instant, GetTaskQueueUserDataRequest)>>,
    store: Arc<FakeStore>,
    updates: Mutex<Vec<UpdateTaskQueueUserDataRequest>>,
    update_error: Mutex<Option<Error>>,
    /// Each update takes a permit once it has been sent.
    update_permits: Option<Semaphore>,
    replications: Mutex<Vec<ReplicateTaskQueueUserDataRequest>>,
    replication_error: Option<Error>,
}

impl FakeClient {
    fn new(replies: impl IntoIterator<Item = Result<GetTaskQueueUserDataResponse>>) -> Self {
        Self {
            replies: Mutex::new(replies.into_iter().collect()),
            ..Default::default()
        }
    }

    fn requests(&self) -> Vec<GetTaskQueueUserDataRequest> {
        let requests = lock(&self.requests);
        requests
            .iter()
            .map(|(_, request)| request.clone())
            .collect()
    }
}

#[async_trait]
impl UserDataClient for FakeClient {
    async fn get_task_queue_user_data(
        &self,
        request: GetTaskQueueUserDataRequest,
        deadline: Option<Instant>,
    ) -> Result<GetTaskQueueUserDataResponse> {
        assert_eq!(current_caller().name, "nsname");
        assert!(deadline.unwrap() > Instant::now());
        lock(&self.requests).push((Instant::now(), request));
        let reply = lock(&self.replies).pop_front();
        match (reply, &self.last_reply) {
            (Some(reply), _) => reply,
            (None, Some(reply)) => Ok(reply.clone()),
            (None, None) => std::future::pending().await,
        }
    }

    async fn update_task_queue_user_data(
        &self,
        request: UpdateTaskQueueUserDataRequest,
        _: Option<Instant>,
    ) -> Result<()> {
        lock(&self.updates).push(request.clone());
        if let Some(permits) = &self.update_permits {
            permits.acquire().await.unwrap().forget();
        }
        if let Some(error) = &*lock(&self.update_error) {
            return Err(error.clone());
        }
        let mut data = request.user_data.unwrap();
        let stored = lock(&self.store.data).as_ref().map_or(0, |d| d.version);
        assert_eq!(data.version, stored);
        data.version += 1;
        self.store.set(data);
        Ok(())
    }

    async fn replicate_task_queue_user_data(
        &self,
        request: ReplicateTaskQueueUserDataRequest,
        _: Option<Instant>,
    ) -> Result<()> {
        lock(&self.replications).push(request);
        self.replication_error.clone().map_or(Ok(()), Err)
    }
}

struct Setup {
    partition: Partition,
    settings: Arc<MemoryClient>,
    store: Arc<FakeStore>,
    client: Arc<dyn UserDataClient>,
    timing: Timing,
    unloads: Arc<Mutex<Vec<UnloadCause>>>,
}

impl Setup {
    fn new(partition: Partition, client: Arc<dyn UserDataClient>) -> Self {
        Self {
            partition,
            settings: MemoryClient::new(),
            store: Arc::default(),
            client,
            timing: Timing::default(),
            unloads: Arc::default(),
        }
    }

    /// The owner, with a client that writes to its store.
    fn owner(namespace_id: &str, client: FakeClient) -> (Self, Arc<FakeClient>) {
        let client = Arc::new(client);
        let partition = family(namespace_id).task_queue(WORKFLOW).root_partition();
        let mut setup = Self::new(partition, client.clone());
        setup.store = client.store.clone();
        (setup, client)
    }

    fn build(&self) -> Arc<UserDataManager> {
        let config = QueueConfig::new(
            &Collection::new(self.settings.clone()),
            "nsname",
            self.partition.task_queue(),
        );
        let unloads = self.unloads.clone();
        let mut manager = UserDataManager::new(UserDataParts {
            partition: self.partition.clone(),
            config: Arc::new(config),
            store: self.store.clone(),
            client: self.client.clone(),
            namespaces: testing::namespaces(),
            time: TokioTime::started_now(),
            unload: Box::new(move |cause| lock(&unloads).push(cause)),
            caller: CallerInfo::background("nsname", caller_type::BACKGROUND_HIGH),
        });
        manager.timing = self.timing.clone();
        Arc::new(manager)
    }

    async fn start(&self) -> Arc<UserDataManager> {
        let manager = self.build();
        manager.start();
        manager.wait_until_initialized().await.unwrap();
        manager
    }
}

fn set<T: temporal_dynamicconfig::SettingType, P: temporal_dynamicconfig::Precedence>(
    settings: &Arc<MemoryClient>,
    setting: &'static temporal_dynamicconfig::Setting<T, P>,
    value: T,
) {
    std::mem::forget(settings.override_setting(setting, value));
}

async fn end(manager: &UserDataManager) {
    manager.stop();
    manager.stopped().await;
}

fn context(limit: Duration) -> CallContext {
    let deadline = Instant::now() + limit.to_std();
    CallContext::new(Some(deadline), CancellationToken::new())
}

fn reply(version: i64) -> Result<GetTaskQueueUserDataResponse> {
    Ok(GetTaskQueueUserDataResponse {
        user_data: Some(versioned(version)),
        ephemeral_data: None,
    })
}

fn get(user_data: i64, ephemeral: i64, wait_new_data: bool) -> GetTaskQueueUserDataRequest {
    GetTaskQueueUserDataRequest {
        namespace_id: "local".to_owned(),
        task_queue: "tq".to_owned(),
        task_queue_type: WORKFLOW.into(),
        last_known_user_data_version: user_data,
        last_known_ephemeral_data_version: ephemeral,
        wait_new_data,
        only_if_loaded: false,
    }
}

fn change(data: TaskQueueUserData, replicate: bool) -> Result<Change> {
    Ok(Change::Update { data, replicate })
}

fn current(manager: &UserDataManager) -> Option<VersionedTaskQueueUserData> {
    manager.user_data().unwrap().map(Arc::unwrap_or_clone)
}

#[tokio::test(start_paused = true)]
async fn owner_loads_on_start() {
    let (setup, client) = Setup::owner("local", FakeClient::default());
    setup.store.set(versioned(2));
    let manager = setup.start().await;
    assert_eq!(current(&manager), Some(versioned(2)));
    assert!(client.requests().is_empty());
    end(&manager).await;
}

#[tokio::test(start_paused = true)]
async fn owner_loads_only_once_without_data() {
    let (setup, _) = Setup::owner("local", FakeClient::default());
    let manager = setup.start().await;
    for _ in 0..2 {
        assert_eq!(current(&manager), None);
        assert_eq!(setup.store.reads(), 1);
    }
    end(&manager).await;
}

#[tokio::test(start_paused = true)]
async fn owner_fails_without_database() {
    let (setup, _) = Setup::owner("local", FakeClient::default());
    let error = Error::unavailable("db is down");
    *lock(&setup.store.error) = Some(error.clone());
    let manager = setup.build();
    manager.start();
    assert_eq!(manager.wait_until_initialized().await, Err(error));
    end(&manager).await;
}

#[tokio::test(start_paused = true)]
async fn owner_takes_newer_data() {
    let (setup, _) = Setup::owner("local", FakeClient::default());
    setup.store.set(versioned(2));
    let manager = setup.start().await;

    // Read again after a few seconds, and then every few minutes.
    sleep(Duration::from_secs(6).to_std()).await;
    assert_eq!(setup.store.reads(), 2);
    sleep(Duration::from_mins(30).to_std()).await;
    assert!((6..=9).contains(&setup.store.reads()));
    assert_eq!(current(&manager), Some(versioned(2)));

    // An error does not matter.
    *lock(&setup.store.error) = Some(Error::unavailable("db is down"));
    sleep(Duration::from_mins(7).to_std()).await;
    *lock(&setup.store.error) = None;

    setup.store.set(versioned(3));
    let mut changes = manager.watch_user_data();
    let changed = changes.wait_for(|state| state.version() == 3);
    timeout(Duration::from_mins(7).to_std(), changed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current(&manager), Some(versioned(3)));
    assert!(lock(&setup.unloads).is_empty());
    end(&manager).await;
}

#[tokio::test(start_paused = true)]
async fn owner_unloads_if_database_goes_back() {
    let (setup, _) = Setup::owner("local", FakeClient::default());
    setup.store.set(versioned(6));
    let manager = setup.start().await;
    setup.store.set(versioned(5));
    sleep(Duration::from_secs(6).to_std()).await;
    assert_eq!(*lock(&setup.unloads), [UnloadCause::Conflict]);
    assert_eq!(current(&manager), Some(versioned(6)));
    end(&manager).await;
    assert_eq!(manager.user_data(), Err(task_queue_closed()));
}

/// Starts a partition whose source always has version 1, and checks the requests.
async fn check_fetches(partition: Partition, source: &str, source_type: TaskQueueType) {
    let is_root = partition.is_root();
    let client = Arc::new(FakeClient {
        last_reply: Some(reply(1).unwrap()),
        ..Default::default()
    });
    let setup = Setup::new(partition, client.clone());
    let manager = setup.start().await;
    assert_eq!(current(&manager), Some(versioned(1)));
    sleep(Duration::from_millis(500).to_std()).await;

    let requests = client.requests();
    // The first one brings news, a few more are fast, and then it waits.
    assert_eq!(requests.len(), 1 + MAX_FAST_FETCHES as usize + 1);
    for (i, request) in requests.iter().enumerate() {
        let is_first = i == 0;
        let expected = GetTaskQueueUserDataRequest {
            task_queue: source.to_owned(),
            task_queue_type: source_type.into(),
            ..get(
                i64::from(!is_first),
                if is_root { -1 } else { 0 },
                !is_first,
            )
        };
        assert_eq!(*request, expected);
    }
    assert_eq!(setup.store.reads(), 0);

    // It waits longer each time.
    sleep(Duration::from_secs(1000).to_std()).await;
    let times: Vec<_> = lock(&client.requests).iter().map(|(t, _)| *t).collect();
    let waits: Vec<_> = times[requests.len() - 1..]
        .windows(2)
        .map(|t| (t[1] - t[0]).as_secs())
        .collect();
    assert_eq!(
        waits,
        [1, 2, 4, 8, 16, 32, 64, 128, 145, 145, 145, 145, 145]
    );
    end(&manager).await;
}

#[tokio::test(start_paused = true)]
async fn child_fetches_from_root() {
    check_fetches(partition(WORKFLOW, 1), "tq", WORKFLOW).await;
    check_fetches(partition(ACTIVITY, 1), "tq", ACTIVITY).await;
}

#[tokio::test(start_paused = true)]
async fn child_fetches_from_parent() {
    let client = Arc::new(FakeClient::default());
    let setup = Setup::new(partition(WORKFLOW, 31), client);
    set(
        &setup.settings,
        &keys::MATCHING_FORWARDER_MAX_CHILDREN_PER_NODE,
        3,
    );
    let source = setup.build().fetch_source().unwrap();
    assert_eq!(source, partition(WORKFLOW, 10));
    assert_eq!(source.rpc_name(), "/_sys/tq/10");
}

#[tokio::test(start_paused = true)]
async fn activity_root_fetches_from_workflow_root() {
    check_fetches(partition(ACTIVITY, 0), "tq", WORKFLOW).await;
}

#[tokio::test(start_paused = true)]
async fn activity_root_ignores_ephemeral_data() {
    let ephemeral_data = Some(VersionedEphemeralData {
        data: Some(EphemeralData {
            partition: vec![ByPartition {
                partition: 1,
                version: Vec::new(),
            }],
            scale: None,
        }),
        version: 123_456_789,
    });
    let response = GetTaskQueueUserDataResponse {
        ephemeral_data,
        ..reply(1).unwrap()
    };
    for (partition, is_ignored) in [
        (partition(ACTIVITY, 0), true),
        (partition(ACTIVITY, 1), false),
    ] {
        let client = Arc::new(FakeClient::new([Ok(response.clone())]));
        let manager = Setup::new(partition, client.clone()).start().await;
        assert_eq!(
            manager.watch_ephemeral_data().borrow().is_none(),
            is_ignored
        );
        sleep(Duration::from_millis(1).to_std()).await;
        let known = client.requests()[1].last_known_ephemeral_data_version;
        assert_eq!(known, if is_ignored { -1 } else { 123_456_789 });
        end(&manager).await;
    }
}

#[tokio::test(start_paused = true)]
async fn sticky_fetches_from_normal() {
    let sticky = |name: &str| {
        let client = Arc::new(FakeClient::default());
        let task_queue = TaskQueueFamily::unchecked("local", "tq").task_queue(WORKFLOW);
        let setup = Setup::new(task_queue.sticky_partition(name), client);
        setup.build().fetch_source().unwrap()
    };
    let sources: Vec<_> = (0..50).map(|i| sticky(&format!("sticky-{i}"))).collect();
    for (i, source) in sources.iter().enumerate() {
        assert_eq!(source.task_queue().name(), "tq");
        assert_eq!(source.kind(), TaskQueueKind::Normal);
        assert!((0..4).contains(&source.partition_id()));
        // Always the same.
        assert_eq!(*source, sticky(&format!("sticky-{i}")));
    }
    assert!((0..4).all(|id| sources.iter().any(|source| source.partition_id() == id)));
}

#[tokio::test(start_paused = true)]
async fn sticky_without_normal_name_has_no_data() {
    let client = Arc::new(FakeClient::default());
    let task_queue = TaskQueueFamily::unchecked("local", "").task_queue(WORKFLOW);
    let setup = Setup::new(task_queue.sticky_partition("sticky"), client.clone());
    let manager = setup.start().await;
    assert_eq!(current(&manager), None);
    manager.stopped().await;
    assert!(client.requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn fetches_again() {
    let client = Arc::new(FakeClient::new([reply(1), reply(2)]));
    let setup = Setup::new(partition(ACTIVITY, 1), client.clone());
    let manager = setup.start().await;
    sleep(Duration::from_millis(100).to_std()).await;
    assert_eq!(current(&manager), Some(versioned(2)));
    let known = |request: &GetTaskQueueUserDataRequest| {
        (request.last_known_user_data_version, request.wait_new_data)
    };
    let requests: Vec<_> = client.requests().iter().map(known).collect();
    assert_eq!(requests, [(0, false), (1, true), (2, true)]);
    end(&manager).await;
}

#[tokio::test(start_paused = true)]
async fn retries_fetch() {
    for (error, is_ready) in [
        (Error::unavailable("wait a sec"), false),
        (Error::unimplemented("older version"), true),
    ] {
        let failure = Err(error);
        let replies = [failure.clone(), failure.clone(), failure, reply(1)];
        let client = Arc::new(FakeClient::new(replies));
        let setup = Setup::new(partition(WORKFLOW, 1), client.clone());
        let manager = setup.build();
        manager.start();

        // The first two retries come after at most 1 and 2 seconds, the third after at least 3.2.
        sleep(Duration::from_millis(3100).to_std()).await;
        assert_eq!(client.requests().len(), 3);
        assert_eq!(manager.initialized.borrow().is_some(), is_ready);
        assert_eq!(current(&manager), None);

        sleep(Duration::from_secs(5).to_std()).await;
        manager.wait_until_initialized().await.unwrap();
        assert_eq!(current(&manager), Some(versioned(1)));
        let waits: Vec<_> = client.requests().iter().map(|r| r.wait_new_data).collect();
        assert_eq!(waits, [false, false, false, false, true]);
        end(&manager).await;
    }
}

#[tokio::test(start_paused = true)]
async fn stop_wakes_everybody() {
    let (setup, _) = Setup::owner("local", FakeClient::default());
    let manager = setup.start().await;
    let waiting = {
        let manager = manager.clone();
        tokio::spawn(async move {
            let context = context(Duration::HOUR);
            manager.handle_get(&get(0, 0, true), &context).await
        })
    };
    sleep(Duration::SECOND.to_std()).await;
    assert!(!waiting.is_finished());
    let start = Instant::now();
    end(&manager).await;
    let empty = GetTaskQueueUserDataResponse::default();
    assert_eq!(waiting.await.unwrap(), Ok(empty.clone()));
    assert_eq!(start.elapsed().as_nanos(), 0);
    let context = context(Duration::HOUR);
    assert_eq!(
        manager.handle_get(&get(0, 0, true), &context).await,
        Ok(empty)
    );
    let update = manager.update(UpdateOptions::default(), None, |_| panic!("closed"));
    assert_eq!(update.await, Err(task_queue_closed()));

    // One that waits for its parent becomes ready.
    let setup = Setup::new(partition(WORKFLOW, 1), Arc::new(FakeClient::default()));
    let manager = setup.build();
    manager.start();
    sleep(Duration::SECOND.to_std()).await;
    assert!(manager.initialized.borrow().is_none());
    end(&manager).await;
    assert_eq!(manager.wait_until_initialized().await, Ok(()));
    assert_eq!(manager.user_data(), Err(task_queue_closed()));
}

#[tokio::test(start_paused = true)]
async fn get_ephemeral_data() {
    let (setup, _) = Setup::owner("local", FakeClient::default());
    let manager = setup.start().await;
    let context = context(Duration::HOUR);
    manager.set_backlog_priorities([(QueueVersion::Unversioned, 10)]);

    let response = manager
        .handle_get(&get(0, 0, false), &context)
        .await
        .unwrap();
    assert_eq!(response.user_data, None);
    let data = response.ephemeral_data.unwrap();
    let expected = ByPartition {
        partition: 0,
        version: vec![ByVersion {
            version: None,
            backlog_priority_levels: 10,
        }],
    };
    assert_eq!(
        data.data.unwrap().partition,
        std::slice::from_ref(&expected)
    );

    let empty = GetTaskQueueUserDataResponse::default();
    for request in [get(0, -1, false), get(0, data.version, false)] {
        assert_eq!(
            manager.handle_get(&request, &context).await,
            Ok(empty.clone())
        );
    }

    // A change at the same time has another version.
    let scale = PartitionScaleInfo {
        read: 4,
        ..Default::default()
    };
    manager.set_partition_scale(Some(scale.clone()));
    let request = get(0, data.version, true);
    let response = manager.handle_get(&request, &context).await.unwrap();
    let new = response.ephemeral_data.unwrap();
    assert!(new.version > data.version);
    let new = new.data.unwrap();
    assert_eq!(
        (new.partition, new.scale),
        (vec![expected], Some(scale.clone()))
    );
    assert_eq!(manager.partition_scale(), Some(scale));
    end(&manager).await;
}

#[tokio::test(start_paused = true)]
async fn ephemeral_data_is_merged() {
    let by_partition = |partition| ByPartition {
        partition,
        version: Vec::new(),
    };
    let scale = |read| PartitionScaleInfo {
        read,
        ..Default::default()
    };
    let client = Arc::new(FakeClient::default());
    let manager = Setup::new(partition(WORKFLOW, 3), client.clone()).build();
    manager.set_backlog_priorities([]);
    // Only the root can set the scale.
    manager.set_partition_scale(Some(scale(9)));
    assert_eq!(manager.partition_scale(), None);
    manager.receive_ephemeral_data(VersionedEphemeralData {
        data: Some(EphemeralData {
            partition: vec![by_partition(0)],
            scale: Some(scale(4)),
        }),
        version: 77,
    });
    assert_eq!(manager.incoming_ephemeral_version(), 77);
    assert_eq!(manager.partition_scale(), Some(scale(4)));
    let merged = manager.watch_ephemeral_data().borrow().clone().unwrap();
    let partitions = &merged.data.as_ref().unwrap().partition;
    assert_eq!(*partitions, [by_partition(0), by_partition(3)]);

    let sticky = family("local").task_queue(WORKFLOW).sticky_partition("s");
    let manager = Setup::new(sticky, client).build();
    manager.set_backlog_priorities([(QueueVersion::Unversioned, 10)]);
    assert!(manager.watch_ephemeral_data().borrow().is_none());
}

#[tokio::test(start_paused = true)]
async fn get_user_data() {
    let (setup, _) = Setup::owner("local", FakeClient::default());
    setup.store.set(versioned(3));
    let owner = setup.start().await;
    let empty = Ok(GetTaskQueueUserDataResponse::default());
    let hour = context(Duration::HOUR);
    assert_eq!(owner.handle_get(&get(2, 0, true), &hour).await, reply(3));
    assert_eq!(owner.handle_get(&get(3, 0, false), &hour).await, empty);
    let error = owner
        .handle_get(&get(-1, 0, false), &hour)
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        "last_known_user_data_version must not be negative"
    );
    let error = owner.handle_get(&get(4, 0, true), &hour).await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    assert_eq!(error.message(), VERSION_TOO_LARGE);

    // Waits as long as configured, or until shortly before the deadline.
    for (limit, expected) in [
        (Duration::HOUR, 290_000),
        (Duration::from_secs(10), 9_000),
        (Duration::from_millis(500), 0),
    ] {
        let start = Instant::now();
        assert_eq!(
            owner.handle_get(&get(3, 0, true), &context(limit)).await,
            empty
        );
        let waited = start.elapsed().as_millis();
        assert!((expected..expected + 5).contains(&waited), "{waited}");
    }
    let canceled = context(Duration::HOUR);
    canceled.canceled.cancel();
    assert_eq!(owner.handle_get(&get(3, 0, true), &canceled).await, empty);
    end(&owner).await;

    // Others wait if the caller has newer data.
    let client = Arc::new(FakeClient::new([reply(3)]));
    let other = Setup::new(partition(WORKFLOW, 1), client).start().await;
    let context = context(Duration::from_secs(10));
    assert_eq!(other.handle_get(&get(4, 0, true), &context).await, empty);
    end(&other).await;
}

#[tokio::test(start_paused = true)]
async fn only_owner_updates() {
    for partition in [partition(WORKFLOW, 1), partition(ACTIVITY, 0)] {
        let manager = Setup::new(partition, Arc::new(FakeClient::default())).build();
        let update = manager.update(UpdateOptions::default(), None, |_| Ok(Change::Unmodified));
        let error = update.await.unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            error.message(),
            "can only mutate user data on root workflow task queue"
        );
        let context = context(Duration::SECOND);
        let error = manager
            .check_propagation(1, 1, 1, &context)
            .await
            .unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    }
}

#[tokio::test(start_paused = true)]
async fn update_checks_and_writes() {
    let (setup, client) = Setup::owner("local", FakeClient::default());
    let manager = setup.start().await;
    let options = UpdateOptions::default;

    // "local" has no other clusters.
    let update = manager.update(options(), None, |data| {
        assert_eq!(*data, TaskQueueUserData::default());
        change(user_data(1), true)
    });
    assert_eq!(update.await, Ok(1));
    assert_eq!(current(&manager), Some(versioned(1)));
    assert_eq!(*lock(&setup.store.data), Some(versioned(1)));
    let request = lock(&client.updates).pop().unwrap();
    assert_eq!(request.namespace_id, "local");
    assert_eq!(request.task_queue, "tq");
    assert_eq!(request.build_ids_added, ["0"]);
    assert!(request.build_ids_removed.is_empty());

    let update = manager.update(options(), None, |_| Ok(Change::Unmodified));
    assert_eq!(update.await, Ok(1));
    let rejected = fairness_overrides_rejected();
    let update = manager.update(options(), None, |_| Err(rejected.clone()));
    assert_eq!(update.await, Err(rejected.clone()));

    let known = |known_version| UpdateOptions {
        known_version,
        ..Default::default()
    };
    let update = manager.update(known(2), None, |_| panic!("wrong version"));
    let error = update.await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::FailedPrecondition);
    assert_eq!(
        error.message(),
        "user data version mismatch: requested: 2, current: 1"
    );

    // The limit only counts for new build IDs.
    setup
        .store
        .task_queues_by_build_id
        .store(3, Ordering::SeqCst);
    let limit = |task_queue_limit_per_build_id| UpdateOptions {
        task_queue_limit_per_build_id,
        ..Default::default()
    };
    let update = manager.update(limit(3), None, |_| change(user_data(2), false));
    let error = update.await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::FailedPrecondition);
    assert_eq!(
        error.message(),
        "Exceeded max task queues allowed to be mapped to a single build ID: 3"
    );
    assert!(lock(&client.updates).is_empty());
    let update = manager.update(limit(3), None, |data| change(data.clone(), false));
    assert_eq!(update.await, Ok(2));
    let update = manager.update(limit(4), None, |_| change(user_data(2), false));
    assert_eq!(update.await, Ok(3));

    // The memory does not change if the write fails.
    let error = Error::unavailable("not now");
    *lock(&client.update_error) = Some(error.clone());
    let update = manager.update(known(3), None, |_| change(user_data(3), false));
    assert_eq!(update.await, Err(error));
    let data = current(&manager).unwrap();
    assert_eq!((data.version, data.data), (3, Some(user_data(2))));
    assert!(lock(&client.replications).is_empty());
    end(&manager).await;
}

/// Otherwise a task that is added while a version becomes current goes to the previous one.
#[tokio::test(start_paused = true)]
async fn requests_wait_for_an_update() {
    let client = FakeClient {
        update_permits: Some(Semaphore::new(0)),
        ..Default::default()
    };
    let (setup, client) = Setup::owner("local", client);
    let manager = setup.start().await;
    let updating = manager.clone();
    let update = tokio::spawn(async move {
        let update = |_: &TaskQueueUserData| change(user_data(1), false);
        updating
            .update(UpdateOptions::default(), None, update)
            .await
    });
    let second = std::time::Duration::from_secs(1);
    let mut latest = Box::pin(manager.latest_user_data());
    let hour = context(Duration::HOUR);
    let request = get(0, 0, false);
    let mut fetched = Box::pin(manager.handle_get(&request, &hour));
    tokio::task::yield_now().await;
    assert_eq!(lock(&client.updates).len(), 1);
    assert!(timeout(second, &mut latest).await.is_err());
    assert!(timeout(second, &mut fetched).await.is_err());
    assert_eq!(current(&manager), None);
    // Nobody waits longer than the caller.
    let short = context(Duration::from_secs(2));
    let empty = Ok(GetTaskQueueUserDataResponse::default());
    let limited = timeout(5 * second, manager.handle_get(&request, &short));
    assert_eq!(limited.await.unwrap(), empty);

    client.update_permits.as_ref().unwrap().add_permits(1);
    assert_eq!(update.await.unwrap(), Ok(1));
    assert_eq!(latest.await.unwrap().map(|data| data.version), Some(1));
    assert_eq!(fetched.await.unwrap().user_data, Some(versioned(1)));
    end(&manager).await;
}

#[tokio::test(start_paused = true)]
async fn update_is_replicated() {
    let info = TaskQueueUserDataReplicationInfo {
        call_id: "call".to_owned(),
        ..Default::default()
    };
    for error in [None, Some(Error::unavailable("publication failed"))] {
        let client = FakeClient {
            replication_error: error.clone(),
            ..Default::default()
        };
        let (setup, client) = Setup::owner("active", client);
        let manager = setup.start().await;
        let options = UpdateOptions {
            replication_info: Some(info.clone()),
            ..Default::default()
        };
        let update = manager.update(options, None, |_| change(user_data(1), true));
        let result = update.await;
        if error.is_none() {
            assert_eq!(result, Ok(1));
        } else {
            let error = result.unwrap_err();
            assert_eq!(*error.kind(), ErrorKind::Unavailable);
            assert_eq!(
                error.message(),
                "storing task queue user data succeeded but publishing to the namespace \
                 replication queue failed, please try again"
            );
        }
        assert_eq!(
            lock(&client.updates)[0].replication_info,
            Some(info.clone())
        );
        let expected = ReplicateTaskQueueUserDataRequest {
            namespace_id: "active".to_owned(),
            task_queue: "tq".to_owned(),
            user_data: Some(user_data(1)),
        };
        assert_eq!(*lock(&client.replications), [expected]);
        assert_eq!(current(&manager), Some(versioned(1)));
        end(&manager).await;
    }
}

/// Connects the partitions of a task queue. Their own requests fail now and then, or always.
struct Tree {
    managers: Vec<Arc<UserDataManager>>,
    store: Arc<FakeStore>,
    is_failing: Arc<AtomicBool>,
}

struct TreeClient {
    managers: std::sync::OnceLock<Vec<Weak<UserDataManager>>>,
    updates: FakeClient,
    is_failing: Arc<AtomicBool>,
}

#[async_trait]
impl UserDataClient for TreeClient {
    async fn get_task_queue_user_data(
        &self,
        request: GetTaskQueueUserDataRequest,
        deadline: Option<Instant>,
    ) -> Result<GetTaskQueueUserDataResponse> {
        if !request.only_if_loaded
            && (self.is_failing.load(Ordering::SeqCst) || rand::random_bool(0.1))
        {
            return Err(Error::unavailable("timeout"));
        }
        let namespace_id = &request.namespace_id;
        let partition =
            Partition::from_rpc_name(&request.task_queue, namespace_id, WORKFLOW).unwrap();
        assert_eq!(request.task_queue_type, i32::from(WORKFLOW));
        let id = partition.partition_id() as usize;
        let Some(manager) = self.managers.get().unwrap()[id].upgrade() else {
            return Err(Error::failed_precondition("not loaded"));
        };
        let context = CallContext::new(deadline, CancellationToken::new());
        manager.handle_get(&request, &context).await
    }

    async fn update_task_queue_user_data(
        &self,
        request: UpdateTaskQueueUserDataRequest,
        deadline: Option<Instant>,
    ) -> Result<()> {
        self.updates
            .update_task_queue_user_data(request, deadline)
            .await
    }

    async fn replicate_task_queue_user_data(
        &self,
        _: ReplicateTaskQueueUserDataRequest,
        _: Option<Instant>,
    ) -> Result<()> {
        panic!("not replicated")
    }
}

impl Tree {
    const PARTITIONS: i64 = 7;

    fn start(is_failing: bool) -> Self {
        let is_failing = Arc::new(AtomicBool::new(is_failing));
        let store = Arc::new(FakeStore::default());
        let client = Arc::new(TreeClient {
            managers: Default::default(),
            updates: FakeClient {
                store: store.clone(),
                ..Default::default()
            },
            is_failing: is_failing.clone(),
        });
        let managers: Vec<_> = (0..Self::PARTITIONS)
            .map(|id| {
                let mut setup = Setup::new(partition(WORKFLOW, id), client.clone());
                setup.store = store.clone();
                // Two levels.
                set(
                    &setup.settings,
                    &keys::MATCHING_FORWARDER_MAX_CHILDREN_PER_NODE,
                    3,
                );
                setup.timing.fetch_retry = Exponential::new(Duration::from_millis(100))
                    .maximum(Duration::SECOND)
                    .expiration(Duration::ZERO);
                setup.build()
            })
            .collect();
        let weak = managers.iter().map(Arc::downgrade).collect();
        assert!(client.managers.set(weak).is_ok());
        for manager in &managers {
            manager.start();
        }
        Self {
            managers,
            store,
            is_failing,
        }
    }

    async fn update(&self) -> i64 {
        let update = self.managers[0].update(UpdateOptions::default(), None, |data| {
            change(data.clone(), false)
        });
        update.await.unwrap()
    }

    async fn end(self) {
        for manager in &self.managers {
            end(manager).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn updates_propagate() {
    let tree = Tree::start(false);
    for version in 1..=20 {
        assert_eq!(tree.update().await, version);
        for manager in &tree.managers {
            let mut changes = manager.watch_user_data();
            let changed = changes.wait_for(|state| state.version() == version);
            timeout(Duration::MINUTE.to_std(), changed)
                .await
                .unwrap()
                .unwrap();
        }
    }
    assert_eq!(lock(&tree.store.data).as_ref().unwrap().version, 20);
    tree.end().await;
}

#[tokio::test(start_paused = true)]
async fn check_propagation() {
    let tree = Tree::start(true);
    let version = tree.update().await;
    let owner = tree.managers[0].clone();
    let check = {
        let owner = owner.clone();
        tokio::spawn(async move {
            let context = context(Duration::HOUR);
            // Only the workflow partitions, as there are no others here.
            owner
                .check_propagation(version, Tree::PARTITIONS, 0, &context)
                .await
        })
    };
    sleep(Duration::from_secs(10).to_std()).await;
    assert!(!check.is_finished());

    let context = context(Duration::SECOND);
    let expired = owner.check_propagation(version, 2, 0, &context).await;
    assert_eq!(*expired.unwrap_err().kind(), ErrorKind::DeadlineExceeded);

    tree.is_failing.store(false, Ordering::SeqCst);
    let checked = timeout(Duration::MINUTE.to_std(), check).await;
    assert_eq!(checked.unwrap().unwrap(), Ok(()));
    for manager in &tree.managers {
        assert_eq!(manager.user_data.borrow().version(), version);
    }
    tree.end().await;
}

#[tokio::test(start_paused = true)]
async fn check_propagation_skips_unloaded_partitions() {
    let failure = |error| Err::<GetTaskQueueUserDataResponse, _>(error);
    let replies = [
        failure(Error::failed_precondition("not loaded")),
        failure(Error::invalid_argument(VERSION_TOO_LARGE)),
        // Too old, so it has to ask again.
        reply(4),
        reply(5),
    ];
    let (setup, client) = Setup::owner("local", FakeClient::new(replies));
    let manager = setup.start().await;
    let caller = CallerInfo::background("nsname", caller_type::BACKGROUND_HIGH);
    let day = context(Duration::HOUR * 24);
    let check = manager.check_propagation(5, 1, 2, &day);
    assert_eq!(scope::background(caller.clone(), check).await, Ok(()));
    let requests = client.requests();
    assert_eq!(requests.len(), 4);
    let is_check = |request: &GetTaskQueueUserDataRequest| {
        request.only_if_loaded
            && request.wait_new_data
            && request.last_known_user_data_version == 4
            && request.task_queue_type == i32::from(ACTIVITY)
    };
    assert!(requests.iter().all(is_check));

    // Another error is only noticed at the deadline.
    lock(&client.replies).push_back(failure(Error::permission_denied("no", "")));
    let minute = context(Duration::MINUTE);
    let start = Instant::now();
    let check = manager.check_propagation(5, 1, 1, &minute);
    let error = scope::background(caller, check).await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::DeadlineExceeded);
    assert_eq!(start.elapsed().as_secs(), 60);

    let canceled = context(Duration::MINUTE);
    canceled.canceled.cancel();
    let error = manager.check_propagation(5, 2, 1, &canceled).await;
    assert_eq!(error, Err(call::canceled()));
    end(&manager).await;
}
