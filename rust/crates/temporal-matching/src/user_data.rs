//! Keeps the user data and the ephemeral data of a partition up to date. Port of
//! `user_data_manager.go`.
//!
//! The root partition of the workflow type owns the user data of all types of its task queue, and
//! alone reads it from the database. Each other partition long-polls its parent, the roots of other
//! types the owner, and sticky queues a partition of their normal queue.
//!
//! Ephemeral data is separate for each type. A partition merges its own with what comes from its
//! parent.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::future::try_join_all;
use temporal_common::backoff::{Exponential, jitter, retry};
use temporal_common::farm::fingerprint32;
use temporal_common::go::Duration;
use temporal_common::headers::{CallerInfo, scope};
use temporal_common::tqid::Partition;
use temporal_namespace::Registry;
use temporal_proto::temporal::api::enums::v1::{TaskQueueKind, TaskQueueType};
use temporal_proto::temporal::server::api::matchingservice::v1::{
    GetTaskQueueUserDataRequest, GetTaskQueueUserDataResponse, ReplicateTaskQueueUserDataRequest,
    TaskQueueUserDataReplicationInfo, UpdateTaskQueueUserDataRequest,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    TaskQueueUserData, VersionedTaskQueueUserData, VersioningData,
};
use temporal_proto::temporal::server::api::taskqueue::v1::ephemeral_data::{
    ByPartition, ByVersion,
};
use temporal_proto::temporal::server::api::taskqueue::v1::{
    EphemeralData, PartitionScaleInfo, VersionedEphemeralData,
};
use tokio::sync::watch;
use tokio::time::{Instant, sleep, sleep_until};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::call::CallContext;
use crate::client::UserDataClient;
use crate::clock::{TimeSource, unix_nanos};
use crate::config::QueueConfig;
use crate::error::{Error, ErrorKind, Result};
use crate::lock;
use crate::queue_key::QueueVersion;
use crate::unload::UnloadCause;
use crate::version_sets::build_id_deltas;

/// After this many fast replies without news, wait before the next request.
const MAX_FAST_FETCHES: u32 = 5;

/// As the last known version: the caller does not want ephemeral data.
const NO_EPHEMERAL_DATA: i64 = -1;

const PROPAGATION_RETRY: Exponential = Exponential::new(Duration::from_millis(500));

const VERSION_TOO_LARGE: &str =
    "requested task queue user data for version greater than known version";

/// The error of a partition that is unloaded.
pub fn task_queue_closed() -> Error {
    Error::unavailable("task queue closed")
}

/// For update functions: the weights would have too many keys.
pub fn fairness_overrides_rejected() -> Error {
    Error::invalid_argument("fairness weight overrides update rejected: exceeding maximum key size")
}

/// The user data in the database.
#[async_trait]
pub trait UserDataStore: Send + Sync {
    /// `None` if the task queue has no user data.
    async fn get_user_data(
        &self,
        namespace_id: &str,
        task_queue: &str,
    ) -> Result<Option<VersionedTaskQueueUserData>>;

    async fn count_task_queues_by_build_id(
        &self,
        namespace_id: &str,
        build_id: &str,
    ) -> Result<i64>;
}

/// `None` if the task queue has no user data.
pub type UserData = Option<Arc<VersionedTaskQueueUserData>>;

/// What a partition knows of the user data.
#[derive(Debug, Clone, Default)]
pub struct UserDataState {
    pub data: UserData,
    /// Whether the partition is unloaded.
    pub is_closed: bool,
}

impl UserDataState {
    pub fn version(&self) -> i64 {
        self.data.as_ref().map_or(0, |data| data.version)
    }
}

#[derive(Debug, Default)]
struct Ephemeral {
    own: EphemeralData,
    incoming: VersionedEphemeralData,
}

#[derive(Debug, Clone, Default)]
pub struct UpdateOptions {
    /// How many task queues may have the same build ID. Zero is no limit.
    pub task_queue_limit_per_build_id: i64,
    /// If not zero, fail unless this is the current version.
    pub known_version: i64,
    /// Who makes the update, for the log.
    pub source: &'static str,
    /// Set if the update comes from another cluster.
    pub replication_info: Option<TaskQueueUserDataReplicationInfo>,
}

/// What an update function wants.
#[derive(Debug)]
pub enum Change {
    Unmodified,
    Update {
        data: TaskQueueUserData,
        /// Whether to send it to the other clusters of the namespace.
        replicate: bool,
    },
}

/// Fixed in production.
#[derive(Debug, Clone)]
struct Timing {
    initial_refresh: Duration,
    min_wait: Duration,
    /// How long before the deadline of a request to answer it.
    return_budget: Duration,
    fetch_retry: Exponential,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            initial_refresh: Duration::from_secs(5),
            min_wait: Duration::SECOND,
            return_budget: Duration::SECOND,
            fetch_retry: Exponential::new(Duration::SECOND)
                .maximum(Duration::from_mins(5))
                .expiration(Duration::ZERO),
        }
    }
}

pub struct UserDataParts {
    pub partition: Partition,
    pub config: Arc<QueueConfig>,
    /// Only the owner uses it.
    pub store: Arc<dyn UserDataStore>,
    pub client: Arc<dyn UserDataClient>,
    pub namespaces: Arc<Registry>,
    pub time: Arc<dyn TimeSource>,
    /// Asks to unload the partition. Must not wait for this manager.
    pub unload: Box<dyn Fn(UnloadCause) + Send + Sync>,
    /// Who calls other nodes in background jobs.
    pub caller: CallerInfo,
}

pub struct UserDataManager {
    parts: UserDataParts,
    timing: Timing,
    is_owner: bool,
    /// Held by the owner while it updates or refreshes the data. Requests wait for it, see
    /// [`Self::latest_user_data`].
    updates: tokio::sync::Mutex<()>,
    user_data: watch::Sender<UserDataState>,
    /// Set after the first attempt to get the data.
    initialized: watch::Sender<Option<Result<()>>>,
    ephemeral: Mutex<Ephemeral>,
    /// Replaced only while `ephemeral` is locked.
    merged: watch::Sender<Option<Arc<VersionedEphemeralData>>>,
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl UserDataManager {
    pub fn new(parts: UserDataParts) -> Self {
        let is_owner =
            parts.partition.is_root() && is_type(&parts.partition, TaskQueueType::Workflow);
        Self {
            parts,
            timing: Timing::default(),
            is_owner,
            updates: tokio::sync::Mutex::default(),
            user_data: watch::Sender::default(),
            initialized: watch::Sender::new(None),
            ephemeral: Mutex::default(),
            merged: watch::Sender::default(),
            stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
        }
    }

    /// Starts to load or fetch the data in the background.
    pub fn start(self: &Arc<Self>) {
        let this = self.clone();
        let job = async move {
            let work = async {
                if this.is_owner {
                    this.keep_loaded().await;
                } else {
                    this.keep_fetched().await;
                }
            };
            this.stop.run_until_cancelled(work).await;
        };
        let caller = self.parts.caller.clone();
        self.tasks.spawn(scope::background(caller, job));
        self.tasks.close();
    }

    /// Ends the background job and wakes everybody who waits for data.
    pub fn stop(&self) {
        self.stop.cancel();
        self.user_data.send_modify(|state| state.is_closed = true);
        self.set_initialized(Ok(()));
    }

    /// Waits until the background job has ended after [`Self::stop`].
    pub async fn stopped(&self) {
        self.tasks.wait().await;
    }

    /// Waits for the first data. The partition is of no use if this fails.
    pub async fn wait_until_initialized(&self) -> Result<()> {
        let mut initialized = self.initialized.subscribe();
        match initialized.wait_for(Option::is_some).await {
            Ok(result) => result.clone().unwrap_or(Ok(())),
            Err(_) => Err(task_queue_closed()),
        }
    }

    /// The first result counts.
    fn set_initialized(&self, result: Result<()>) {
        self.initialized.send_if_modified(|current| {
            let is_first = current.is_none();
            if is_first {
                *current = Some(result);
            }
            is_first
        });
    }

    /// Fails if the partition is unloaded.
    pub fn user_data(&self) -> Result<UserData> {
        let state = self.user_data.borrow();
        if state.is_closed {
            return Err(task_queue_closed());
        }
        Ok(state.data.clone())
    }

    /// Like [`Self::user_data`], but waits if the owner is just updating or refreshing the data. Requests
    /// need this: a task that is added while a version becomes current goes to that version. In Go all
    /// readers wait, because the lock of the data is held meanwhile.
    pub async fn latest_user_data(&self) -> Result<UserData> {
        let _updates = self.updates.lock().await;
        self.user_data()
    }

    /// To wait for changes of the user data. Go calls a function instead.
    pub fn watch_user_data(&self) -> watch::Receiver<UserDataState> {
        self.user_data.subscribe()
    }

    /// To wait for changes of the merged ephemeral data. Go calls a function instead.
    pub fn watch_ephemeral_data(&self) -> watch::Receiver<Option<Arc<VersionedEphemeralData>>> {
        self.merged.subscribe()
    }

    fn set_user_data(&self, message: &str, data: UserData) {
        let version = data.as_ref().map_or(0, |data| data.version);
        tracing::info!(partition = %self.parts.partition.rpc_name(), version, "{message}");
        self.user_data.send_modify(|state| state.data = data);
    }

    async fn read(&self) -> Result<UserData> {
        let task_queue = self.parts.partition.task_queue();
        let data = self
            .parts
            .store
            .get_user_data(task_queue.namespace_id(), task_queue.name())
            .await?;
        Ok(data.map(Arc::new))
    }

    /// The job of the owner.
    async fn keep_loaded(&self) {
        let loaded = self.read().await.map(|data| {
            self.set_user_data("loaded user data from db", data);
        });
        self.set_initialized(loaded);

        // The previous owner may have changed the data after it was read. So read it again soon, and
        // then from time to time.
        sleep(jitter(self.timing.initial_refresh, 0.1).to_std()).await;
        while self.refresh().await {
            let interval = self.parts.config.get_user_data_refresh();
            sleep(jitter(interval, 0.2).to_std()).await;
        }
        (self.parts.unload)(UnloadCause::Conflict);
    }

    /// Checks whether somebody else has changed the data. Returns false if the database has older
    /// data than the memory.
    async fn refresh(&self) -> bool {
        // An update in between would make the data that was read look old.
        let _updates = self.updates.lock().await;
        let stored = match self.read().await {
            Ok(stored) => stored,
            Err(error) => {
                tracing::warn!(%error, "could not refresh user data");
                return true;
            }
        };
        let version = stored.as_ref().map_or(0, |data| data.version);
        let expected = self.user_data.borrow().version();
        if version < expected {
            tracing::error!(
                version,
                expected,
                "user data version mismatch: db had older data; unloading"
            );
            return false;
        }
        if version > expected {
            self.set_user_data(
                "user data version mismatch: db had newer data; reloading",
                stored,
            );
        }
        true
    }

    /// The partition to fetch from. `None` if it is unknown, because old SDKs do not send the normal
    /// name of a sticky queue.
    fn fetch_source(&self) -> Option<Partition> {
        let Self { parts, .. } = self;
        let task_queue = parts.partition.task_queue();
        let workflow = task_queue.family().task_queue(TaskQueueType::Workflow);
        if parts.partition.is_root() {
            return Some(workflow.root_partition());
        }
        if parts.partition.kind() == TaskQueueKind::Normal {
            let degree = parts.config.forwarder_max_children_per_node();
            // A child has a parent, and the degree is positive.
            return parts.partition.parent(degree).ok();
        }
        if task_queue.name().is_empty() {
            return None;
        }
        let hash = i64::from(fingerprint32(parts.partition.rpc_name().as_bytes()));
        Some(workflow.normal_partition(hash % parts.config.num_read_partitions()))
    }

    /// The job of all others.
    async fn keep_fetched(&self) {
        let Some(source) = self.fetch_source() else {
            // The only effect of having no data is that pollers with versions are not kicked off.
            self.set_initialized(Ok(()));
            return;
        };
        let mut has_fetched = false;
        let mut fast_fetches = 0;
        let mut min_wait = self.timing.min_wait;
        loop {
            let start = Instant::now();
            // Long polls only start after the first success.
            let fetch = || self.fetch(&source, has_fetched);
            let result = retry(&self.timing.fetch_retry, |_| true, None, fetch).await;
            let elapsed = Duration::from_nanos(crate::clock::duration_nanos(start.elapsed()));
            has_fetched |= result.is_ok();

            // Normally the next request follows at once. But do not spin if the source is broken and
            // always answers fast.
            let has_changed = result.unwrap_or(false);
            if has_changed || elapsed >= self.timing.min_wait {
                fast_fetches = 0;
                min_wait = self.timing.min_wait;
            } else if fast_fetches < MAX_FAST_FETCHES {
                // A few are normal when the first pollers of versions arrive.
                fast_fetches += 1;
            } else {
                sleep((min_wait - elapsed).to_std()).await;
                // Well below the timeout, to tell fast answers from timeouts.
                let limit = self.parts.config.get_user_data_long_poll_timeout() / 2;
                min_wait = (min_wait * 2).min(limit);
            }
        }
    }

    /// Returns whether there is another version of the user data.
    async fn fetch(&self, source: &Partition, wait_new_data: bool) -> Result<bool> {
        let known_version = self.user_data.borrow().version();
        let request = GetTaskQueueUserDataRequest {
            namespace_id: source.namespace_id().to_owned(),
            task_queue: source.rpc_name(),
            task_queue_type: source.task_type(),
            last_known_user_data_version: known_version,
            last_known_ephemeral_data_version: self.incoming_ephemeral_version(),
            wait_new_data,
            only_if_loaded: false,
        };
        let timeout = self.parts.config.get_user_data_long_poll_timeout();
        let deadline = Instant::now() + timeout.to_std();
        let response = self
            .parts
            .client
            .get_task_queue_user_data(request, Some(deadline))
            .await
            .inspect_err(|error| {
                tracing::error!(%error, "error fetching user data from parent");
                if *error.kind() == ErrorKind::Unimplemented {
                    // An older version has no user data. Go on without, but keep trying.
                    self.set_initialized(Ok(()));
                }
            })?;
        let mut has_changed = false;
        // Without data there is no news.
        if let Some(data) = response.user_data {
            has_changed = data.version != known_version;
            self.set_user_data("fetched user data from parent", Some(Arc::new(data)));
        }
        if let Some(data) = response.ephemeral_data {
            self.receive_ephemeral_data(data);
        }
        self.set_initialized(Ok(()));
        Ok(has_changed)
    }

    /// Changes the user data, also in the other clusters if necessary, and returns its version. Only
    /// the owner can do it.
    ///
    /// The node that owns the user data of the namespace writes it. If the caller gives up in the
    /// meantime, the owner finds out with the next refresh whether it was written.
    pub async fn update(
        &self,
        options: UpdateOptions,
        deadline: Option<Instant>,
        update: impl FnOnce(&TaskQueueUserData) -> Result<Change> + Send,
    ) -> Result<i64> {
        self.update_observed(options, deadline, update, None).await
    }

    pub(crate) async fn update_observed(
        &self,
        options: UpdateOptions,
        deadline: Option<Instant>,
        update: impl FnOnce(&TaskQueueUserData) -> Result<Change> + Send,
        mut trace: Option<&mut crate::replication_events::WriteObservation>,
    ) -> Result<i64> {
        if !self.is_owner {
            return Err(Error::invalid_argument(
                "can only mutate user data on root workflow task queue",
            ));
        }
        if let Some(t) = trace.as_deref_mut() {
            t.stage = "initialization_wait";
        }
        self.wait_until_initialized().await?;
        let (version, to_replicate) = self
            .write(options, deadline, update, trace.as_deref_mut())
            .await?;
        if let Some(t) = trace.as_deref_mut() {
            t.stage = "follow_up_namespace_lookup";
        }
        let Some(data) = to_replicate else {
            return Ok(version);
        };
        let task_queue = self.parts.partition.task_queue();
        let namespace_id = task_queue.namespace_id();
        let namespace = self.parts.namespaces.by_id(namespace_id).await?;
        if !namespace.is_replicated() {
            return Ok(version);
        }
        let request = ReplicateTaskQueueUserDataRequest {
            namespace_id: namespace_id.to_owned(),
            task_queue: task_queue.name().to_owned(),
            user_data: data.data.clone(),
        };
        let client = &self.parts.client;
        if let Some(t) = trace.as_deref_mut() {
            t.stage = "follow_up_publication";
        }
        let publication = client
            .replicate_task_queue_user_data(request, deadline)
            .await;
        if let Some(t) = trace {
            t.fields["follow_up_publication_status"] = serde_json::json!(
                publication
                    .as_ref()
                    .err()
                    .map_or("OK", |e| temporal_common::error::code_name(e.code()))
            );
        }
        if let Err(error) = publication {
            tracing::error!(
                %error,
                "failed to publish a replication task after updating task queue user data"
            );
            return Err(Error::unavailable(
                "storing task queue user data succeeded but publishing to the namespace \
                 replication queue failed, please try again",
            ));
        }
        Ok(version)
    }

    /// Returns the version, and the data if it has to be replicated.
    async fn write(
        &self,
        options: UpdateOptions,
        deadline: Option<Instant>,
        update: impl FnOnce(&TaskQueueUserData) -> Result<Change> + Send,
        mut trace: Option<&mut crate::replication_events::WriteObservation>,
    ) -> Result<(i64, UserData)> {
        if let Some(t) = trace.as_deref_mut() {
            t.stage = "cached_user_data";
        }
        let _updates = self.updates.lock().await;
        let current = self.user_data()?;
        let version = current.as_ref().map_or(0, |data| data.version);
        if let Some(t) = trace.as_deref_mut() {
            t.fields["cached_storage_version"] = serde_json::json!(version);
        }
        if options.known_version > 0 && options.known_version != version {
            return Err(Error::failed_precondition(format!(
                "user data version mismatch: requested: {}, current: {version}",
                options.known_version
            )));
        }
        let no_data = TaskQueueUserData::default();
        let previous = current
            .as_ref()
            .and_then(|data| data.data.as_ref())
            .unwrap_or(&no_data);
        let source = options.source;
        let change = update(previous).inspect_err(|error| {
            if *error != fairness_overrides_rejected() {
                tracing::error!(%error, source, "user data update function failed");
            }
        })?;
        let Change::Update { data, replicate } = change else {
            return Ok((version, None));
        };

        let no_versions = VersioningData::default();
        let (added, removed) = build_id_deltas(
            previous.versioning_data.as_ref().unwrap_or(&no_versions),
            data.versioning_data.as_ref().unwrap_or(&no_versions),
        );
        let task_queue = self.parts.partition.task_queue();
        let namespace_id = task_queue.namespace_id();
        let limit = options.task_queue_limit_per_build_id;
        if limit > 0 {
            for build_id in &added {
                let store = &self.parts.store;
                let count = store
                    .count_task_queues_by_build_id(namespace_id, build_id)
                    .await?;
                if count >= limit {
                    return Err(Error::failed_precondition(format!(
                        "Exceeded max task queues allowed to be mapped to a single build ID: \
                         {limit}"
                    )));
                }
            }
        }

        let request = UpdateTaskQueueUserDataRequest {
            namespace_id: namespace_id.to_owned(),
            task_queue: task_queue.name().to_owned(),
            user_data: Some(VersionedTaskQueueUserData {
                data: Some(data.clone()),
                version,
            }),
            build_ids_added: added,
            build_ids_removed: removed,
            replication_info: options.replication_info,
        };
        let client = &self.parts.client;
        if let Some(t) = trace.as_deref_mut() {
            t.stage = "owner_rpc";
        }
        let outcome = client.update_task_queue_user_data(request, deadline).await;
        if let Some(t) = trace {
            t.owner(outcome.as_ref().err());
        }
        outcome.inspect_err(|error| {
            tracing::error!(
                %error,
                "failed to push new user data to owning matching node for namespace"
            );
        })?;

        let version = version + 1;
        let data = Arc::new(VersionedTaskQueueUserData {
            data: Some(data),
            version,
        });
        tracing::info!(version, source, "modified user data");
        self.set_user_data("modified user data", Some(data.clone()));
        Ok((version, replicate.then_some(data)))
    }

    /// Answers a request for data that is newer than what the caller has. It waits for such data if
    /// the caller wants that. The answer is empty if there is none in time.
    pub async fn handle_get(
        &self,
        request: &GetTaskQueueUserDataRequest,
        context: &CallContext,
    ) -> Result<GetTaskQueueUserDataResponse> {
        let last_version = request.last_known_user_data_version;
        let last_ephemeral = request.last_known_ephemeral_data_version;
        if last_version < 0 {
            return Err(Error::invalid_argument(
                "last_known_user_data_version must not be negative",
            ));
        }
        let now = Instant::now();
        let mut end = now + self.parts.config.get_user_data_long_poll_timeout().to_std();
        if let Some(deadline) = context.deadline {
            let budget = self.timing.return_budget.to_std();
            end = end.min(deadline.checked_sub(budget).unwrap_or(now));
        }

        let mut user_data = self.user_data.subscribe();
        let mut merged = self.merged.subscribe();
        // The result is checked below. The update may take longer than the caller waits.
        tokio::select! {
            biased;
            _ = self.latest_user_data() => {}
            _ = context.ended() => return Ok(GetTaskQueueUserDataResponse::default()),
            () = sleep_until(end) => return Ok(GetTaskQueueUserDataResponse::default()),
        }
        loop {
            let state = user_data.borrow_and_update().clone();
            let ephemeral = merged.borrow_and_update().clone();
            if state.is_closed {
                // Probably another node owns the partition now. The caller tries again and finds it.
                return Ok(GetTaskQueueUserDataResponse::default());
            }
            let version = state.version();
            let new_user_data = state.data.filter(|data| data.version > last_version);
            let new_ephemeral = ephemeral.filter(|data| {
                last_ephemeral != NO_EPHEMERAL_DATA && data.version > last_ephemeral
            });
            if new_user_data.is_some() || new_ephemeral.is_some() {
                return Ok(GetTaskQueueUserDataResponse {
                    user_data: new_user_data.map(Arc::unwrap_or_clone),
                    ephemeral_data: new_ephemeral.map(Arc::unwrap_or_clone),
                });
            }
            // Others than the owner may lag behind the caller. The owner may only do so for a moment
            // after it has changed, and the caller tries again. Ephemeral data may always lag.
            if self.is_owner && version > 0 && version < last_version {
                tracing::error!(last_version, version, "{VERSION_TOO_LARGE}");
                return Err(Error::invalid_argument(VERSION_TOO_LARGE));
            }
            if !request.wait_new_data {
                return Ok(GetTaskQueueUserDataResponse::default());
            }
            tokio::select! {
                biased;
                _ = context.ended() => return Ok(GetTaskQueueUserDataResponse::default()),
                () = sleep_until(end) => return Ok(GetTaskQueueUserDataResponse::default()),
                _ = user_data.changed() => {}
                _ = merged.changed() => {}
            }
        }
    }

    /// Waits until all loaded partitions have at least this version of the user data. Only the owner
    /// can do it.
    pub async fn check_propagation(
        &self,
        version: i64,
        workflow_partitions: i64,
        activity_partitions: i64,
        context: &CallContext,
    ) -> Result<()> {
        if !self.is_owner {
            return Err(Error::invalid_argument(
                "CheckTaskQueueUserDataPropagation must be called on root workflow task queue",
            ));
        }
        if version < 1 {
            return Err(Error::invalid_argument(
                "CheckTaskQueueUserDataPropagation must wait for version >= 1",
            ));
        }
        let workflow = (1..workflow_partitions).map(|id| (id, TaskQueueType::Workflow));
        let activity = (0..activity_partitions).map(|id| (id, TaskQueueType::Activity));
        let is_retryable = |error: &Error| {
            // With several updates at once, a partition may not have the previous one yet.
            error.message().contains(VERSION_TOO_LARGE) || error.is_client_transient()
        };
        let checks = workflow.chain(activity).map(|(id, task_type)| {
            let check = move || self.check_partition(version, id, task_type, context.deadline);
            retry(PROPAGATION_RETRY, is_retryable, None, check)
        });
        let all = async {
            if let Err(error) = try_join_all(checks).await {
                // As in Go, the caller only learns that it took too long.
                tracing::warn!(%error, "could not check the propagation of user data");
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            biased;
            error = context.ended() => Err(error),
            () = all => Ok(()),
        }
    }

    async fn check_partition(
        &self,
        version: i64,
        id: i64,
        task_type: TaskQueueType,
        deadline: Option<Instant>,
    ) -> Result<()> {
        let task_queue = self.parts.partition.task_queue();
        let request = GetTaskQueueUserDataRequest {
            namespace_id: task_queue.namespace_id().to_owned(),
            task_queue: task_queue.normal_partition(id).rpc_name(),
            task_queue_type: task_type.into(),
            last_known_user_data_version: version - 1,
            last_known_ephemeral_data_version: 0,
            wait_new_data: true,
            only_if_loaded: true,
        };
        let client = &self.parts.client;
        match client.get_task_queue_user_data(request, deadline).await {
            Ok(response)
                if response
                    .user_data
                    .as_ref()
                    .is_some_and(|data| data.version >= version) =>
            {
                Ok(())
            }
            Ok(_) => Err(Error::unavailable("retry")),
            // The partition is not loaded. It gets the newest data when it is.
            Err(error) if *error.kind() == ErrorKind::FailedPrecondition => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Sets which priorities of this partition have a significant backlog, as a bit field for each
    /// version. Only normal partitions have such data.
    pub fn set_backlog_priorities(&self, levels: impl IntoIterator<Item = (QueueVersion, i64)>) {
        let partition = &self.parts.partition;
        if partition.kind() != TaskQueueKind::Normal {
            return;
        }
        let version = levels
            .into_iter()
            .map(|(version, backlog_priority_levels)| ByVersion {
                version: version.to_deployment_version(),
                backlog_priority_levels,
            })
            .collect();
        let by_partition = ByPartition {
            partition: partition.partition_id() as i32,
            version,
        };
        self.change_ephemeral_data(|data| data.own.partition = vec![by_partition]);
    }

    /// Tells the other partitions how many there are. Only the root can do it.
    pub fn set_partition_scale(&self, scale: Option<PartitionScaleInfo>) {
        if self.parts.partition.is_root() {
            self.change_ephemeral_data(|data| data.own.scale = scale);
        }
    }

    pub fn partition_scale(&self) -> Option<PartitionScaleInfo> {
        let merged = self.merged.borrow();
        merged.as_ref()?.data.as_ref()?.scale.clone()
    }

    fn receive_ephemeral_data(&self, data: VersionedEphemeralData) {
        // The roots of other types do not ask the owner for it, because it is separate. An older
        // version may send it anyway.
        if !self.parts.partition.is_root() {
            self.change_ephemeral_data(|current| current.incoming = data);
        }
    }

    fn incoming_ephemeral_version(&self) -> i64 {
        if self.parts.partition.is_root() {
            return NO_EPHEMERAL_DATA;
        }
        lock(&self.ephemeral).incoming.version
    }

    fn change_ephemeral_data(&self, change: impl FnOnce(&mut Ephemeral)) {
        let mut ephemeral = lock(&self.ephemeral);
        change(&mut ephemeral);
        let own = &ephemeral.own;
        let incoming = ephemeral.incoming.data.clone().unwrap_or_default();
        let mut partition = incoming.partition;
        partition.extend_from_slice(&own.partition);
        let data = EphemeralData {
            partition,
            // It comes from the root, so only one of them is set.
            scale: incoming.scale.or_else(|| own.scale.clone()),
        };
        // Go only uses the time, but then a change at the same time would go unnoticed.
        let previous = self.merged.borrow().as_ref().map_or(0, |data| data.version);
        let version = unix_nanos(&*self.parts.time).max(previous + 1);
        self.merged
            .send_replace(Some(Arc::new(VersionedEphemeralData {
                data: Some(data),
                version,
            })));
    }
}

fn is_type(partition: &Partition, task_type: TaskQueueType) -> bool {
    partition.task_type() == i32::from(task_type)
}

#[cfg(test)]
mod tests;
