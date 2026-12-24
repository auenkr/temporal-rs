//! Decides which limiters apply to the tasks of a partition. Port of `fc_manager.go`.

use std::sync::Arc;

use prost::Message;
use temporal_common::baggage;
use temporal_common::tqid::{Partition, PartitionKind};
use temporal_proto::temporal::api::common::v1::Priority;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::ConcurrencyLimit;
use temporal_proto::temporal::server::api::persistence::v1::TaskInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::{LimiterHint, LimiterHints, SlotOwner};
use tonic::metadata::MetadataMap;
#[cfg(test)]
use tonic::metadata::MetadataValue;

use crate::clock::{NANOS_PER_MILLI, proto_nanos};
use crate::error::Result;
use crate::fc::{Callback, CheckError, FlowControlled, Limiter, LimiterConfig, Readiness, Tx};
use crate::limiter::Params;
use crate::rate_limits::RateLimits;
use crate::task::{EFFECTIVE_PRIORITY_FACTOR, Task};

/// The trailer in which a partition tells another what it knows about limiters. Because of the
/// suffix, gRPC encodes the value.
const HINTS_TRAILER: &str = "fchints-bin";

/// Returns the concurrency limit of the queue and the version of its configuration. `None` if
/// there is none or limits are disabled.
pub type ConcurrencyLimitSource =
    Box<dyn Fn() -> Result<Option<(ConcurrencyLimit, i64)>> + Send + Sync>;

pub struct FcManager {
    namespace_id: Arc<str>,
    queue_type: TaskQueueType,
    rate_limits: Arc<RateLimits>,
    readiness: Arc<Readiness>,
    concurrency_limit: ConcurrencyLimitSource,
    concurrency_key: Arc<str>,
    local_key: Arc<str>,
}

/// A task with its limiters.
pub struct LimitedTask {
    pub task: Arc<Task>,
    pub limiters: Vec<Limiter>,
    queue_type: TaskQueueType,
}

impl FlowControlled for LimitedTask {
    fn limiters(&self) -> &[Limiter] {
        &self.limiters
    }

    fn priority_and_age(&self) -> (i32, i64) {
        let created = self.task.create_time();
        (
            self.task.effective_priority / EFFECTIVE_PRIORITY_FACTOR,
            created.map_or(0, |time| proto_nanos(&time).div_euclid(NANOS_PER_MILLI)),
        )
    }

    fn slot_owner(&self) -> Option<SlotOwner> {
        self.task.slot_owner(self.queue_type)
    }
}

impl FcManager {
    pub fn new(
        partition: &Partition,
        rate_limits: Arc<RateLimits>,
        readiness: Arc<Readiness>,
        concurrency_limit: ConcurrencyLimitSource,
    ) -> Self {
        let name = partition.task_queue().name();
        let queue_type = partition.task_type();
        let id = match partition.partition_kind() {
            PartitionKind::Normal(id) => *id,
            _ => 0,
        };
        Self {
            namespace_id: partition.namespace_id().into(),
            queue_type: TaskQueueType::try_from(queue_type).unwrap_or(TaskQueueType::Unspecified),
            rate_limits,
            readiness,
            concurrency_limit,
            // All partitions share the limiter. The last number is for a future division of it.
            concurrency_key: format!("wholequeue/{name}/{queue_type}/0").into(),
            // The length keeps names and fairness keys with slashes from colliding.
            local_key: format!("lim/{queue_type}/{id}/{}/{name}", name.len()).into(),
        }
    }

    /// Finds the limiters for a task. If the concurrency limit is not known, there are none.
    pub fn limit(&self, task: Arc<Task>) -> LimitedTask {
        LimitedTask {
            limiters: self.limiters(&task).unwrap_or_default(),
            task,
            queue_type: self.queue_type,
        }
    }

    fn limiters(&self, task: &Task) -> Result<Vec<Limiter>> {
        let mut limiters = Vec::new();
        // Standalone activities, which have a component, are not limited yet, nor are workflow
        // tasks.
        if self.queue_type == TaskQueueType::Activity
            && task.event().is_some()
            && task
                .event_data()
                .is_none_or(|data| data.component_ref.is_empty())
            && let Some((limit, config_version)) = (self.concurrency_limit)()?
        {
            limiters.push(Limiter {
                key: self.concurrency_key.clone(),
                config: LimiterConfig::Concurrency(Some(limit)),
                config_version,
            });
        }
        self.update_whole_queue_rate(&mut limiters);

        let priority = task.priority();
        let per_key = self.rate_limits.per_key_limit(priority);
        if limits(per_key) {
            let fairness_key = priority.map_or("", |priority| &priority.fairness_key);
            limiters.push(Limiter {
                key: format!("fk{}/{fairness_key}", self.local_key).into(),
                config: LimiterConfig::LocalRate(per_key),
                config_version: 0,
            });
        }
        Ok(limiters)
    }

    /// Applies the current rate limit of the queue.
    pub fn update_whole_queue_rate(&self, limiters: &mut Vec<Limiter>) {
        let params = self.rate_limits.whole_queue_limit();
        let limiter = Limiter {
            key: self.local_key.clone(),
            config: LimiterConfig::LocalRate(params),
            config_version: 0,
        };
        let position = limiters.iter().position(|l| l.is_same(&limiter));
        match (position, limits(params)) {
            (Some(i), true) => limiters[i] = limiter,
            (Some(i), false) => drop(limiters.remove(i)),
            (None, true) => limiters.push(limiter),
            (None, false) => {}
        }
    }

    /// Checks whether a task may be dispatched, as far as this process knows, and takes tokens for
    /// it. If not, `callback` is called when it may be.
    pub fn check(
        &self,
        task: &LimitedTask,
        callback: Option<&Callback>,
    ) -> Result<Option<Tx>, CheckError> {
        let Some(mut tx) = self.readiness.new_tx(&self.namespace_id, task, callback) else {
            return Ok(None);
        };
        if task.task.is_forwarded() {
            // The partition that forwarded the task has checked it.
            tx.skip_check()?;
        } else {
            tx.check()?;
        }
        Ok(Some(tx))
    }

    pub fn cancel_all_callbacks(&self, callback: &Callback) {
        self.readiness
            .cancel_all_callbacks(&self.namespace_id, callback);
    }

    /// Takes tokens for activities that history wants to start without matching. Returns how many
    /// it may start, up to `requested`.
    pub fn grant_eager_tokens(&self, priority: Option<Priority>, requested: i32) -> i32 {
        if requested <= 0 {
            return 0;
        }
        let info = TaskInfo {
            priority,
            create_time: Some(std::time::SystemTime::now().into()),
            ..Default::default()
        };
        let task = Arc::new(Task::for_sync_match(info, None).0);
        let Ok(limiters) = self.limiters(&task) else {
            return 0;
        };
        if limiters.is_empty() {
            return requested;
        }
        // Nobody would release concurrency slots.
        let is_local = |limiter: &Limiter| matches!(limiter.config, LimiterConfig::LocalRate(_));
        if !limiters.iter().all(is_local) {
            return 0;
        }
        let task = LimitedTask {
            task,
            limiters,
            queue_type: self.queue_type,
        };
        let mut granted = 0;
        while granted < requested
            && let Ok(tx) = self.check(&task, None)
        {
            if let Some(mut tx) = tx {
                tx.close();
            }
            granted += 1;
        }
        granted
    }
}

fn limits(params: Params) -> bool {
    params.limited() || params.never()
}

/// Sends the hints in the trailer of the current request to the partition that forwarded a task.
pub fn send_hints(hints: Vec<LimiterHint>) {
    if !hints.is_empty() {
        baggage::set_trailer(HINTS_TRAILER, LimiterHints { hints }.encode_to_vec());
    }
}

/// What a peer sends with [`send_hints`].
#[cfg(test)]
pub(crate) fn set_hints_trailer(trailer: &mut MetadataMap, hints: Vec<LimiterHint>) {
    let bytes = LimiterHints { hints }.encode_to_vec();
    trailer.insert_bin(HINTS_TRAILER, MetadataValue::from_bytes(&bytes));
}

/// Reads the hints in the trailer of a response. They are optional, so malformed ones are ignored.
pub fn hints_from_trailer(trailer: &MetadataMap) -> Vec<LimiterHint> {
    trailer
        .get_bin(HINTS_TRAILER)
        .and_then(|value| value.to_bytes().ok())
        .and_then(|bytes| LimiterHints::decode(bytes).ok())
        .map(|message| message.hints)
        .unwrap_or_default()
}

#[cfg(test)]
impl FcManager {
    /// For the root partition of an activity task queue without concurrency limit.
    pub(crate) fn for_test(rate_limits: Arc<RateLimits>, readiness: Arc<Readiness>) -> Self {
        use temporal_common::tqid::TaskQueueFamily;
        let task_queue =
            TaskQueueFamily::unchecked("nsid", "tq").task_queue(TaskQueueType::Activity);
        let no_limit = Box::new(|| Ok(None));
        Self::new(
            &task_queue.root_partition(),
            rate_limits,
            readiness,
            no_limit,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use temporal_common::go;
    use temporal_common::tqid::TaskQueueFamily;
    use temporal_proto::temporal::server::api::enums::v1::LimiterType;

    use super::*;
    use crate::clock::EventTimeSource;
    use crate::error::Error;
    use crate::fc::local_only;

    fn params(rate: f64, burst_millis: u64) -> Params {
        Params::new(rate, Duration::from_millis(burst_millis))
    }

    fn manager(whole_queue: Params, per_key: Params) -> (FcManager, EventTimeSource) {
        let time = EventTimeSource::new();
        time.advance(go::Duration::HOUR);
        let rates = RateLimits::unlimited_for_test();
        rates.set_for_test(whole_queue, per_key);
        let readiness = local_only(Arc::new(time.clone()));
        (FcManager::for_test(Arc::new(rates), readiness), time)
    }

    fn fairness_key(key: &str) -> Option<Priority> {
        Some(Priority {
            fairness_key: key.to_owned(),
            ..Default::default()
        })
    }

    #[test]
    fn keys() {
        let family = TaskQueueFamily::unchecked("ns", "a/b");
        let task_queue = family.task_queue(TaskQueueType::Activity);
        for (partition, want) in [
            (task_queue.normal_partition(3), "lim/2/3/3/a/b"),
            (task_queue.sticky_partition("sticky"), "lim/2/0/3/a/b"),
        ] {
            let rates = Arc::new(RateLimits::unlimited_for_test());
            let readiness = local_only(Arc::new(EventTimeSource::new()));
            let manager = FcManager::new(&partition, rates, readiness, Box::new(|| Ok(None)));
            assert_eq!(&*manager.local_key, want);
            assert_eq!(&*manager.concurrency_key, "wholequeue/a/b/2/0");
        }

        let (manager, _) = manager(params(1.0, 0), params(1.0, 0));
        let info = TaskInfo {
            priority: fairness_key("k"),
            ..Default::default()
        };
        let task = manager.limit(Arc::new(Task::for_sync_match(info, None).0));
        let keys: Vec<_> = task.limiters.iter().map(|l| &*l.key).collect();
        assert_eq!(keys, ["lim/2/0/2/tq", "fklim/2/0/2/tq/k"]);
    }

    #[tokio::test]
    async fn initial_grants() {
        for (rate, want) in [(0.0, 0), (1.0, 2), (10.0, 11)] {
            let time = EventTimeSource::new();
            time.advance(go::Duration::HOUR);
            let rates = RateLimits::new(1e12, rate, 1, Arc::new(|| 1.0));
            let manager = FcManager::for_test(Arc::new(rates), local_only(Arc::new(time)));
            assert_eq!(manager.grant_eager_tokens(None, 20), want, "rate {rate}");
            assert_eq!(manager.grant_eager_tokens(None, 1), 0, "rate {rate}");
        }
    }

    #[tokio::test]
    async fn grants_respect_the_whole_queue_limit() {
        let (manager, _) = manager(params(2.0, 500), Params::NO_LIMIT);
        assert_eq!(manager.grant_eager_tokens(None, -1), 0);
        assert_eq!(manager.grant_eager_tokens(None, 5), 2);
        assert_eq!(manager.grant_eager_tokens(None, 1), 0);
    }

    #[tokio::test]
    async fn grants_without_limits() {
        let (manager, _) = manager(Params::NO_LIMIT, Params::NO_LIMIT);
        assert_eq!(manager.grant_eager_tokens(None, 1000), 1000);
    }

    #[tokio::test]
    async fn fairness_keys_have_separate_limits() {
        let (manager, time) = manager(Params::NO_LIMIT, params(1.0, 0));
        assert_eq!(manager.grant_eager_tokens(fairness_key("one"), 20), 1);
        assert_eq!(manager.grant_eager_tokens(fairness_key("one"), 1), 0);
        assert_eq!(manager.grant_eager_tokens(fairness_key("two"), 1), 1);
        time.advance(go::Duration::SECOND);
        assert_eq!(manager.grant_eager_tokens(fairness_key("one"), 2), 1);
    }

    #[tokio::test]
    async fn a_blocked_fairness_key_uses_no_capacity_of_others() {
        let (manager, _) = manager(params(2.0, 500), params(1.0, 0));
        assert_eq!(manager.grant_eager_tokens(fairness_key("first"), 10), 1);
        assert_eq!(manager.grant_eager_tokens(fairness_key("first"), 1), 0);
        assert_eq!(manager.grant_eager_tokens(fairness_key("second"), 10), 1);
        assert_eq!(manager.grant_eager_tokens(fairness_key("second"), 1), 0);
    }

    #[tokio::test]
    async fn eager_and_regular_dispatch_share_tokens() {
        let task = || Arc::new(Task::for_sync_match(TaskInfo::default(), None).0);

        let (eager_first, _) = manager(params(1.0, 0), Params::NO_LIMIT);
        assert_eq!(eager_first.grant_eager_tokens(None, 1), 1);
        let result = eager_first.check(&eager_first.limit(task()), None);
        assert_eq!(result.err(), Some(CheckError::LocalLimiterBlocked));

        let (regular_first, _) = manager(params(1.0, 0), Params::NO_LIMIT);
        let tx = regular_first.check(&regular_first.limit(task()), None);
        tx.unwrap().unwrap().close();
        assert_eq!(regular_first.grant_eager_tokens(None, 1), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_grants() {
        let (manager, _) = manager(params(10.0, 1000), Params::NO_LIMIT);
        let manager = Arc::new(manager);
        let callers: Vec<_> = (0..16)
            .map(|_| {
                let manager = manager.clone();
                tokio::spawn(async move { manager.grant_eager_tokens(None, 5) })
            })
            .collect();
        let mut total = 0;
        for caller in callers {
            total += caller.await.unwrap();
        }
        assert_eq!(total, 11);
    }

    #[tokio::test]
    async fn queues_with_a_concurrency_limit_grant_nothing() {
        let (mut manager, _) = manager(params(1.0, 0), Params::NO_LIMIT);
        let limit = ConcurrencyLimit {
            concurrent_tasks: 10,
        };
        manager.concurrency_limit = Box::new(move || Ok(Some((limit, 4))));
        assert_eq!(manager.grant_eager_tokens(None, 1), 0);

        // A task of a component only has the rate limit.
        let limiters = |component_ref: &'static [u8]| {
            let info = TaskInfo {
                component_ref: component_ref.into(),
                ..Default::default()
            };
            let task = Task::for_sync_match(info, None).0;
            manager.limit(Arc::new(task)).limiters
        };
        let configs: Vec<_> = limiters(b"").iter().map(|l| l.config_version).collect();
        assert_eq!(configs, [4, 0]);
        let of_component = limiters(b"activity ref");
        assert_eq!(of_component.len(), 1);
        assert!(matches!(
            of_component[0].config,
            LimiterConfig::LocalRate(_)
        ));

        manager.concurrency_limit = Box::new(|| Err(Error::unavailable("no user data")));
        assert_eq!(manager.grant_eager_tokens(None, 1), 0);
        manager.concurrency_limit = Box::new(|| Ok(None));
        assert_eq!(manager.grant_eager_tokens(None, 1), 1, "no token was used");
    }

    #[test]
    fn hints_in_the_trailer() {
        let hint = LimiterHint {
            limiter_type: LimiterType::Concurrency.into(),
            key: "key".to_owned(),
            generation: 3,
            available_slots_hint: 7,
        };
        let mut trailer = MetadataMap::new();
        assert_eq!(hints_from_trailer(&trailer), []);
        let sent = Arc::new(baggage::Baggage::default());
        baggage::sync_scope(sent.clone(), || send_hints(Vec::new()));
        assert!(sent.trailers().is_empty());
        baggage::sync_scope(sent.clone(), || send_hints(vec![hint.clone()]));
        let bytes = MetadataValue::from_bytes(&sent.trailers()[HINTS_TRAILER]);
        trailer.insert_bin(HINTS_TRAILER, bytes);
        assert_eq!(hints_from_trailer(&trailer), [hint]);

        trailer.insert_bin(HINTS_TRAILER, MetadataValue::from_bytes(b"\xff\xff"));
        assert_eq!(hints_from_trailer(&trailer), []);
    }
}
