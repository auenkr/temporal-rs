//! The schedulers of the history queues (`queue_factory_base.go` and the factories of the queues).
//!
//! The workers belong to the host. Namespaces and priorities share them by weight, and each
//! destination of the outbound queue has its own. In front of them, each shard has a rate limit and
//! drops the tasks of deleted namespaces.
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use temporal_common::circuit_breaker::{self, CircuitBreaker};
use temporal_common::clock::{RealTimeSource, TimeSource};
use temporal_common::go::{Duration, Value};
use temporal_common::metrics::defs::names::OPERATION_OUTBOUND_QUEUE_PROCESSOR_SCOPE;
use temporal_common::metrics::{Handler, tags};
use temporal_common::quotas::calculator::{QuotaLogger, cluster_aware_quota};
use temporal_common::quotas::{
    DelayedRateLimiter, DynamicRateLimiter, ForRequests, MapRequestRateLimiter,
    MultiRequestRateLimiter, PriorityRateLimiter, RequestRateLimiter, Unlimited,
};
use temporal_dynamicconfig::convert::Map;
use temporal_dynamicconfig::keys::{self, CircuitBreakerSettings};
use temporal_dynamicconfig::{
    Collection, Global, Namespace, Property, Setting, SettingType, Subscription,
};
use temporal_history::queues::{
    BreakerTask, ChannelKey, Executable, FairScheduler, LimitedScheduler, NamespaceStateGate,
    QueueScheduler, TaskLabels, outbound_group,
};
use temporal_history::scheduler::{
    ExecutionQueueOptions, FifoScheduler, GroupByScheduler, PoolOptions, Priority,
    RateLimitOptions, RateLimitedTask, Runnable, WorkerPool,
};
use temporal_history::shard::{QuotaScaler, ShardCount, ShardServices};
use temporal_history::tasks::Category;
use temporal_history::tasks::predicates::OutboundGroup;
use temporal_membership::ServiceName;
use temporal_namespace::{CallbackId, Lookup, Registry};

use crate::startup::Shared;

/// Tasks that wait for a worker. The others wait in the channels, where weights matter.
const QUEUE_SIZE: usize = 10;
const MEMORY_TIMER_QUEUE_SIZE: usize = 1024;
const DEFAULT_WEIGHT: i64 = 1;

pub(super) fn read<T: SettingType>(
    property: Property<T, Global>,
) -> temporal_history::queues::Property<T> {
    Arc::new(move || property.get())
}

/// The schedulers that all shards of this host share.
pub struct Schedulers {
    by_category: BTreeMap<Category, Arc<dyn QueueScheduler>>,
    fair: Vec<Arc<FairScheduler>>,
    namespaces: Arc<Registry>,
    callbacks: Mutex<Vec<CallbackId>>,
    config: Arc<Collection>,
    shards: Arc<OnceLock<QuotaScaler>>,
    limiter: Arc<dyn RequestRateLimiter>,
}

impl Schedulers {
    pub fn new(shared: &Shared) -> Result<Self, String> {
        let config = &shared.dynamic_config;
        let namespaces = &shared.namespaces;
        let members = shared
            .monitor
            .resolver(ServiceName::History)
            .map_err(|e| e.to_string())?;
        let shards = Arc::<OnceLock<QuotaScaler>>::default();
        let rates = Rates::new(
            config,
            Arc::new(move || members.available_member_count()),
            shards.clone(),
        );

        let archival = || Property::fixed(Map::from([("preemptable".into(), Value::Int(10))]));
        let fair = [
            (
                Category::TRANSFER,
                &keys::TRANSFER_PROCESSOR_SCHEDULER_WORKER_COUNT,
                keys::TRANSFER_PROCESSOR_SCHEDULER_ACTIVE_ROUND_ROBIN_WEIGHTS.get(config),
                keys::TRANSFER_PROCESSOR_SCHEDULER_STANDBY_ROUND_ROBIN_WEIGHTS.get(config),
            ),
            (
                Category::TIMER,
                &keys::TIMER_PROCESSOR_SCHEDULER_WORKER_COUNT,
                keys::TIMER_PROCESSOR_SCHEDULER_ACTIVE_ROUND_ROBIN_WEIGHTS.get(config),
                keys::TIMER_PROCESSOR_SCHEDULER_STANDBY_ROUND_ROBIN_WEIGHTS.get(config),
            ),
            (
                Category::VISIBILITY,
                &keys::VISIBILITY_PROCESSOR_SCHEDULER_WORKER_COUNT,
                keys::VISIBILITY_PROCESSOR_SCHEDULER_ACTIVE_ROUND_ROBIN_WEIGHTS.get(config),
                keys::VISIBILITY_PROCESSOR_SCHEDULER_STANDBY_ROUND_ROBIN_WEIGHTS.get(config),
            ),
            (
                Category::ARCHIVAL,
                &keys::ARCHIVAL_PROCESSOR_SCHEDULER_WORKER_COUNT,
                archival(),
                archival(),
            ),
        ]
        .map(|(category, workers, active, standby)| {
            let weights = Weights {
                active,
                standby,
                namespaces: namespaces.clone(),
                current_cluster: shared.cluster.current_cluster_name().to_owned(),
            };
            (category, Arc::new(fair(shared, workers, weights)))
        });

        let mut by_category: BTreeMap<Category, Arc<dyn QueueScheduler>> = BTreeMap::new();
        for (category, scheduler) in &fair {
            by_category.insert(*category, scheduler.clone());
        }
        let workers = keys::MEMORY_TIMER_PROCESSOR_SCHEDULER_WORKER_COUNT.get(config);
        let memory = FifoScheduler::<dyn Executable>::new(MEMORY_TIMER_QUEUE_SIZE, workers);
        by_category.insert(Category::MEMORY_TIMER, Arc::new(memory));
        let names = {
            let namespaces = namespaces.clone();
            move |id: &str| Some(namespaces.cached(Lookup::Id(id))?.name().to_owned())
        };
        let outbound = Outbound::new(config, Arc::new(names), &shared.metrics);
        by_category.insert(Category::OUTBOUND, Arc::new(Arc::new(outbound).scheduler()));

        Ok(Self {
            by_category,
            fair: fair.into_iter().map(|(_, scheduler)| scheduler).collect(),
            namespaces: namespaces.clone(),
            callbacks: Mutex::default(),
            config: config.clone(),
            shards,
            limiter: limiter(&Arc::new(rates)),
        })
    }

    /// From now on, this host gets a share of the limits for the cluster by the number of its shards.
    pub fn follow_shards(&self, count: ShardCount, total: i32) -> Result<(), String> {
        // Only fails if it was called before, for the same controller.
        let _ = self.shards.set(QuotaScaler::new(count, total)?);
        Ok(())
    }

    pub fn start(&self) {
        let mut callbacks = self
            .callbacks
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for scheduler in &self.fair {
            let notify = scheduler.weights_notifier();
            let id = self
                .namespaces
                .register_callback("history task scheduler", move |_, _| notify());
            callbacks.push(id);
        }
        drop(callbacks);
        for scheduler in self.by_category.values() {
            scheduler.start();
        }
    }

    pub async fn stop(&self) {
        let callbacks = std::mem::take(
            &mut *self
                .callbacks
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        for id in callbacks {
            self.namespaces.unregister_callback(id);
        }
        for scheduler in self.by_category.values() {
            scheduler.stop().await;
        }
    }

    /// The scheduler of a queue of one shard. Stopping the shard must not stop it.
    pub fn for_queue(
        &self,
        category: Category,
        services: &ShardServices,
    ) -> Arc<dyn QueueScheduler> {
        let base = self.by_category[&category].clone();
        if category == Category::MEMORY_TIMER {
            return base;
        }
        let config = &self.config;
        let delay = keys::TASK_SCHEDULER_RATE_LIMITER_STARTUP_DELAY
            .get(config)
            .get();
        let mut limiter = self.limiter.clone();
        if delay > Duration::ZERO {
            // Fails only for a negative delay.
            let delayed = DelayedRateLimiter::new(limiter.clone(), delay, &*services.time_source);
            if let Ok(delayed) = delayed {
                limiter = Arc::new(delayed);
            }
        }
        let limited = LimitedScheduler::new(
            base,
            limiter,
            RateLimitOptions {
                enabled: read(keys::TASK_SCHEDULER_ENABLE_RATE_LIMITER.get(config)),
                shadow_mode: read(keys::TASK_SCHEDULER_ENABLE_RATE_LIMITER_SHADOW_MODE.get(config)),
            },
            TaskLabels {
                namespaces: services.namespaces.clone(),
                current_cluster: services.clusters.current_cluster_name().to_owned(),
                names: Arc::new(()),
            },
            services.time_source.clone(),
            &services.metrics,
        );
        if ![Category::TRANSFER, Category::TIMER, Category::OUTBOUND].contains(&category) {
            return Arc::new(limited);
        }
        let namespaces = services.namespaces.clone();
        Arc::new(NamespaceStateGate {
            inner: Arc::new(limited),
            state: Arc::new(move |id| {
                let namespace = namespaces.cached(Lookup::Id(id))?;
                Some((namespace.name().to_owned(), namespace.state()))
            }),
            metrics: services.metrics.clone(),
        })
    }
}

fn fair(
    shared: &Shared,
    workers: &'static Setting<i64, Global>,
    weights: Weights,
) -> FairScheduler {
    let config = &shared.dynamic_config;
    let options = ExecutionQueueOptions {
        enabled: read(keys::TASK_SCHEDULER_ENABLE_EXECUTION_QUEUE_SCHEDULER.get(config)),
        max_queues: read(keys::TASK_SCHEDULER_EXECUTION_QUEUE_SCHEDULER_MAX_QUEUES.get(config)),
        ttl: read(keys::TASK_SCHEDULER_EXECUTION_QUEUE_SCHEDULER_QUEUE_TTL.get(config)),
        concurrency: read(
            keys::TASK_SCHEDULER_EXECUTION_QUEUE_SCHEDULER_QUEUE_CONCURRENCY.get(config),
        ),
    };
    FairScheduler::new(
        Arc::new(FifoScheduler::<dyn Executable>::new(
            QUEUE_SIZE,
            workers.get(config),
        )),
        options,
        move |key| weights.of(key),
        read(keys::TASK_SCHEDULER_INACTIVE_CHANNEL_DELETION_DELAY.get(config)),
        shared.metrics.clone(),
        Arc::new(RealTimeSource),
    )
}

/// The configured weights of a queue. An empty map stands for the defaults.
struct Weights {
    active: Property<Map, Namespace>,
    standby: Property<Map, Namespace>,
    namespaces: Arc<Registry>,
    current_cluster: String,
}

impl Weights {
    fn of(&self, key: &ChannelKey) -> i64 {
        let namespace = self.namespaces.cached(Lookup::Id(&key.namespace_id));
        if namespace.is_none() {
            tracing::warn!(
                "wf-namespace-id" = %key.namespace_id,
                "Unable to find namespace, using active namespace task channel weight"
            );
        }
        let name = namespace.as_ref().map_or("", |n| n.name());
        let standby = namespace
            .as_ref()
            .is_some_and(|n| !n.is_active_in(&self.current_cluster));
        let weights = if standby { &self.standby } else { &self.active };
        weight(&weights.value(name), standby, key.priority)
    }
}

fn default_weight(standby: bool, priority: Priority) -> i64 {
    match priority {
        Priority::High if !standby => 10,
        Priority::Low if !standby => 9,
        _ => DEFAULT_WEIGHT,
    }
}

/// `ConvertDynamicConfigValueToWeights` and what the scheduler does with its result.
fn weight(weights: &Map, standby: bool, priority: Priority) -> i64 {
    if weights.is_empty() {
        return default_weight(standby, priority);
    }
    let mut found = 0;
    for (key, value) in weights {
        let weight = match value {
            Value::Int(weight) => Some(*weight),
            Value::Float(weight) => Some(*weight as i64),
            _ => None,
        };
        let (Some(name), Some(weight)) = (Priority::from_name(key), weight) else {
            tracing::error!(
                key,
                ?value,
                "Unknown task priority name or type of weight, fallback to default weights"
            );
            return default_weight(false, priority);
        };
        if name == priority {
            found = weight;
        }
    }
    if found > 0 {
        return found;
    }
    tracing::warn!(
        "task-priority" = priority.name(),
        "priority-weight" = found,
        "default-weight" = DEFAULT_WEIGHT,
        "Task priority weight not specified or is invalid, using default weight"
    );
    DEFAULT_WEIGHT
}

/// A limit for each host and one for the cluster, which replaces it if it is set.
struct Limit<P: 'static> {
    host: Property<i64, P>,
    cluster: Property<i64, P>,
}

/// How many tasks per second this host may start (`QueueSchedulerRateLimiterProvider`).
struct Rates {
    members: Arc<dyn Fn() -> usize + Send + Sync>,
    shards: Arc<OnceLock<QuotaScaler>>,
    /// Without a limit for tasks, that for requests to the database applies.
    all: [Limit<Global>; 2],
    namespace: [Limit<Namespace>; 2],
    log_all: QuotaLogger,
    log_namespace: QuotaLogger,
}

impl Rates {
    fn new(
        config: &Arc<Collection>,
        members: Arc<dyn Fn() -> usize + Send + Sync>,
        shards: Arc<OnceLock<QuotaScaler>>,
    ) -> Self {
        Self {
            members,
            shards,
            all: [
                Limit {
                    host: keys::TASK_SCHEDULER_MAX_QPS.get(config),
                    cluster: keys::TASK_SCHEDULER_GLOBAL_MAX_QPS.get(config),
                },
                Limit {
                    host: keys::HISTORY_PERSISTENCE_MAX_QPS.get(config),
                    cluster: keys::HISTORY_PERSISTENCE_GLOBAL_MAX_QPS.get(config),
                },
            ],
            namespace: [
                Limit {
                    host: keys::TASK_SCHEDULER_NAMESPACE_MAX_QPS.get(config),
                    cluster: keys::TASK_SCHEDULER_GLOBAL_NAMESPACE_MAX_QPS.get(config),
                },
                Limit {
                    host: keys::HISTORY_PERSISTENCE_NAMESPACE_MAX_QPS.get(config),
                    cluster: keys::HISTORY_PERSISTENCE_GLOBAL_NAMESPACE_MAX_QPS.get(config),
                },
            ],
            log_all: QuotaLogger::new("task-scheduler-host"),
            log_namespace: QuotaLogger::new("task-scheduler-namespace"),
        }
    }

    fn share(&self, host: i64, cluster: i64) -> f64 {
        let members = || (self.members)();
        match self.shards.get() {
            Some(shards) => shards.quota(Some(&members), host, cluster),
            None => cluster_aware_quota(Some(&members), host, cluster),
        }
    }

    fn all(&self) -> f64 {
        let [tasks, persistence] = &self.all;
        let rate = self.share(tasks.host.get(), tasks.cluster.get());
        if self.log_all.observe("", rate) > 0.0 {
            return rate;
        }
        self.share(persistence.host.get(), persistence.cluster.get())
    }

    fn namespace(&self, name: &str) -> f64 {
        let [tasks, persistence] = &self.namespace;
        let rate = self.share(tasks.host.value(name), tasks.cluster.value(name));
        if self.log_namespace.observe(name, rate) > 0.0 {
            return rate;
        }
        let rate = self.share(
            persistence.host.value(name),
            persistence.cluster.value(name),
        );
        if rate > 0.0 { rate } else { self.all() }
    }
}

/// Limits the tasks of the host and of each namespace. Tasks also use up the tokens of less urgent
/// ones (`NewPrioritySchedulerRateLimiter`).
fn limiter(rates: &Arc<Rates>) -> Arc<dyn RequestRateLimiter> {
    let for_priority = |priority: Priority| {
        let namespace = {
            let rates = rates.clone();
            MapRequestRateLimiter::per_caller(move |request| {
                let name = request.caller.clone();
                if name.is_empty() {
                    return Arc::new(Unlimited);
                }
                let rates = rates.clone();
                Arc::new(ForRequests(DynamicRateLimiter::incoming(move || {
                    rates.namespace(&name)
                })))
            })
        };
        let rates = rates.clone();
        let all = ForRequests(DynamicRateLimiter::incoming(move || rates.all()));
        let both: Arc<dyn RequestRateLimiter> = Arc::new(MultiRequestRateLimiter::new(vec![
            Arc::new(namespace),
            Arc::new(all),
        ]));
        (priority as i32, both)
    };
    let limiters = Priority::ALL.map(for_priority);
    let priority = |request: &temporal_common::quotas::Request| {
        Priority::from_caller_type(&request.caller_type).unwrap_or(Priority::Preemptable) as i32
    };
    Arc::new(PriorityRateLimiter::new(priority, BTreeMap::from(limiters)))
}

type NamespaceNames = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Gives each destination its own workers, rate limit and circuit breaker
/// (`outbound_queue_factory.go`).
struct Outbound {
    config: Arc<Collection>,
    names: NamespaceNames,
    metrics: Handler,
    destinations: Mutex<HashMap<OutboundGroup, Arc<Destination>>>,
}

struct Destination {
    limiter: Arc<DynamicRateLimiter>,
    breaker: Arc<CircuitBreaker>,
    _settings: Subscription,
}

fn breaker_settings(settings: &CircuitBreakerSettings) -> circuit_breaker::Settings {
    circuit_breaker::Settings {
        max_requests: settings.max_requests as u32,
        interval: settings.interval,
        timeout: settings.timeout,
    }
}

/// Which side of a Nexus call the tasks of a group are, for the log.
fn nexus_stage(task_group: &str) -> Option<&'static str> {
    match task_group {
        "nexus" | "nexusoperations.Invocation" | "nexusoperations.Cancelation" => {
            Some("caller-outbound")
        }
        "callbacks.Invocation" | "callback.invoke" => Some("handler-outbound"),
        _ => None,
    }
}

impl Outbound {
    fn new(config: &Arc<Collection>, names: NamespaceNames, metrics: &Handler) -> Self {
        let operation = tags::operation(OPERATION_OUTBOUND_QUEUE_PROCESSOR_SCOPE);
        Self {
            config: config.clone(),
            names,
            metrics: metrics.with_tags(&[operation]),
            destinations: Mutex::default(),
        }
    }

    fn name(&self, group: &OutboundGroup) -> String {
        (self.names)(&group.namespace_id).unwrap_or_default()
    }

    fn metrics(&self, group: &OutboundGroup) -> Handler {
        let name = (self.names)(&group.namespace_id);
        self.metrics.with_tags(&[
            tags::namespace(name.as_deref().unwrap_or(&group.namespace_id)),
            tags::destination(&group.destination),
        ])
    }

    fn destination(self: &Arc<Self>, group: &OutboundGroup) -> Arc<Destination> {
        let mut destinations = self
            .destinations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(destination) = destinations.get(group) {
            return destination.clone();
        }
        let destination = Arc::new(self.create_destination(group));
        destinations.insert(group.clone(), destination.clone());
        destination
    }

    fn create_destination(self: &Arc<Self>, group: &OutboundGroup) -> Destination {
        let rate = keys::OUTBOUND_QUEUE_HOST_SCHEDULER_MAX_TASK_RPS.get(&self.config);
        // Weak, because this is part of the destinations.
        let outbound = Arc::downgrade(self);
        let key = group.clone();
        let limiter = DynamicRateLimiter::outgoing(move || {
            let name = outbound.upgrade().map(|o| o.name(&key)).unwrap_or_default();
            rate.value((&name, &key.destination))
        });

        let name = self.name(group);
        let log = {
            let (group, name) = (group.clone(), name.clone());
            move |from: circuit_breaker::State, to: circuit_breaker::State| {
                tracing::warn!(
                    component = "outbound-queue-processor",
                    "wf-namespace" = %name,
                    "wf-namespace-id" = %group.namespace_id,
                    destination = %group.destination,
                    "task-group" = %group.task_group,
                    "nexus-stage" = nexus_stage(&group.task_group),
                    "from-state" = %from,
                    "to-state" = %to,
                    "outbound queue circuit breaker state change"
                );
            }
        };
        let time: Arc<dyn TimeSource> = Arc::new(RealTimeSource);
        let breaker = Arc::new(CircuitBreaker::new(Default::default(), time, log));
        let target = breaker.clone();
        let (settings, subscription) = keys::OUTBOUND_QUEUE_CIRCUIT_BREAKER_SETTINGS
            .get(&self.config)
            .subscribe((&name, &group.destination), move |settings| {
                target.update_settings(breaker_settings(&settings));
            });
        breaker.update_settings(breaker_settings(&settings));
        Destination {
            limiter: Arc::new(limiter),
            breaker,
            _settings: subscription,
        }
    }

    fn runnable(self: &Arc<Self>, task: Arc<dyn Executable>) -> Box<dyn Runnable> {
        let group = outbound_group(task.task());
        let destination = self.destination(&group);
        let metrics = self.metrics(&group);
        Box::new(RateLimitedTask {
            task: Arc::new(BreakerTask {
                task,
                breaker: destination.breaker.clone(),
                metrics: metrics.clone(),
            }),
            limiter: destination.limiter.clone(),
            metrics,
        })
    }

    fn pool_options(self: &Arc<Self>, group: &OutboundGroup) -> PoolOptions {
        let read = |setting: &'static Setting<i64, temporal_dynamicconfig::Destination>| {
            let property = setting.get(&self.config);
            let (outbound, group) = (self.clone(), group.clone());
            let read = move || property.value((&outbound.name(&group), &group.destination));
            Arc::new(read) as temporal_history::queues::Property<i64>
        };
        PoolOptions {
            concurrency: read(&keys::OUTBOUND_QUEUE_GROUP_LIMITER_CONCURRENCY),
            buffer_size: read(&keys::OUTBOUND_QUEUE_GROUP_LIMITER_BUFFER_SIZE),
        }
    }

    fn scheduler(self: Arc<Self>) -> GroupByScheduler<dyn Executable, OutboundGroup> {
        let for_pools = self.clone();
        GroupByScheduler::<dyn Executable, OutboundGroup>::new(
            |task| outbound_group(task.task()),
            move |task| self.runnable(task),
            move |group| WorkerPool::new(for_pools.pool_options(group), for_pools.metrics(group)),
        )
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::circuit_breaker::State;
    use temporal_common::quotas::Request;
    use temporal_dynamicconfig::{Constraints, MemoryClient};

    use super::*;

    fn weights(values: &[(&str, Value)]) -> Map {
        let values = values.iter().cloned();
        values.map(|(key, value)| (key.to_owned(), value)).collect()
    }

    #[test]
    fn weights_of_priorities() {
        let all = |map: &Map, standby| Priority::ALL.map(|p| weight(map, standby, p));
        assert_eq!(all(&Map::new(), false), [10, 9, 1]);
        assert_eq!(all(&Map::new(), true), [1, 1, 1]);

        let some = weights(&[("high", Value::Int(5)), ("low", Value::Float(2.9))]);
        assert_eq!(all(&some, true), [5, 2, 1]);
        let invalid = weights(&[("high", Value::Int(-5)), ("low", Value::Int(0))]);
        assert_eq!(all(&invalid, false), [1, 1, 1]);
        for (key, value) in [
            ("medium", Value::Int(3)),
            ("low", Value::String("3".into())),
        ] {
            let broken = weights(&[("high", Value::Int(5)), (key, value)]);
            assert_eq!(all(&broken, true), [10, 9, 1]);
        }
    }

    fn rates(client: &Arc<MemoryClient>, shards: Arc<OnceLock<QuotaScaler>>) -> Rates {
        Rates::new(&Collection::new(client.clone()), Arc::new(|| 2), shards)
    }

    #[test]
    fn rates_fall_back_to_those_of_persistence() {
        let client = MemoryClient::new();
        client
            .override_setting(&keys::HISTORY_PERSISTENCE_MAX_QPS, 100)
            .forget();
        client
            .override_setting(&keys::HISTORY_PERSISTENCE_NAMESPACE_MAX_QPS, 0)
            .forget();
        let shards = Arc::<OnceLock<QuotaScaler>>::default();
        let rates = rates(&client, shards.clone());
        assert_eq!((rates.all(), rates.namespace("ns")), (100.0, 100.0));

        client
            .override_setting(&keys::HISTORY_PERSISTENCE_NAMESPACE_MAX_QPS, 50)
            .forget();
        assert_eq!((rates.all(), rates.namespace("ns")), (100.0, 50.0));

        client
            .override_setting(&keys::TASK_SCHEDULER_GLOBAL_MAX_QPS, 40)
            .forget();
        client
            .override_setting(&keys::TASK_SCHEDULER_NAMESPACE_MAX_QPS, 7)
            .forget();
        assert_eq!((rates.all(), rates.namespace("ns")), (20.0, 7.0));

        // Three of four shards.
        let (_sender, count) = tokio::sync::watch::channel(Some(3));
        assert!(shards.set(QuotaScaler::new(count, 4).unwrap()).is_ok());
        assert_eq!((rates.all(), rates.namespace("ns")), (30.0, 7.0));
    }

    #[test]
    fn urgent_tasks_use_up_the_limit_of_others() {
        let client = MemoryClient::new();
        client
            .override_setting(&keys::TASK_SCHEDULER_MAX_QPS, 2)
            .forget();
        client
            .override_setting(&keys::TASK_SCHEDULER_NAMESPACE_MAX_QPS, 1)
            .forget();
        let limiter = limiter(&Arc::new(rates(&client, Arc::default())));
        let now = RealTimeSource.now();
        let allowed = |caller: &str, priority: Priority| {
            let request = Request {
                tokens: 1,
                caller: caller.into(),
                caller_type: priority.caller_type().into(),
                ..Default::default()
            };
            (0..10).filter(|_| limiter.allow(now, &request)).count()
        };
        // Bursts of two seconds: two for a namespace and four for the host.
        assert_eq!(allowed("a", Priority::High), 2);
        assert_eq!(allowed("a", Priority::Low), 0);
        assert_eq!(allowed("", Priority::High), 2);
        assert_eq!(allowed("b", Priority::High), 0);
    }

    fn group(destination: &str) -> OutboundGroup {
        OutboundGroup {
            task_group: "nexus".into(),
            namespace_id: "id".into(),
            destination: destination.into(),
        }
    }

    #[test]
    fn destinations_have_their_own_limits() {
        let client = MemoryClient::new();
        let slow = Constraints {
            namespace: "name".into(),
            destination: "slow".into(),
            ..Default::default()
        };
        client
            .partial_override(
                &keys::OUTBOUND_QUEUE_GROUP_LIMITER_CONCURRENCY,
                vec![(slow, 3)],
            )
            .forget();
        let names = |id: &str| (id == "id").then(|| "name".to_owned());
        let config = Collection::new(client);
        let outbound = Arc::new(Outbound::new(&config, Arc::new(names), &Handler::noop()));
        let concurrency = |destination| (outbound.pool_options(&group(destination)).concurrency)();
        assert_eq!((concurrency("slow"), concurrency("other")), (3, 100));

        let slow = outbound.destination(&group("slow"));
        for _ in 0..6 {
            slow.breaker.allow().unwrap().done(false);
        }
        let state = |destination| outbound.destination(&group(destination)).breaker.state();
        assert_eq!(
            (state("slow"), state("other")),
            (State::Open, State::Closed)
        );
    }

    #[test]
    fn stages() {
        assert_eq!(nexus_stage("nexus"), Some("caller-outbound"));
        assert_eq!(
            nexus_stage("callbacks.Invocation"),
            Some("handler-outbound")
        );
        assert_eq!(nexus_stage("WorkerCommands"), None);
    }
}
