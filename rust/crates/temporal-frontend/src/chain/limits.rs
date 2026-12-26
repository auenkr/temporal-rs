//! Limits on the rate of requests and on the number of concurrent long polls
//! (`common/rpc/interceptor/{rate_limit,namespace_rate_limit,concurrent_request_limit}.go` and the
//! limiters that `service/frontend/fx.go` makes for them).

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicI32, Ordering},
    },
};

use chrono::{DateTime, Utc};
use temporal_common::{
    clock,
    error::ServiceError,
    go::Duration,
    headers::{self, caller_type},
    metrics::{
        Handler,
        defs::{HOST_RPS_LIMIT, NAMESPACE_RATE_LIMIT_WAIT_LATENCY, SERVICE_PENDING_REQUESTS},
        tags,
    },
    quotas::{
        INCOMING_BURST_RATIO, MapRequestRateLimiter, OPERATOR_PRIORITY, PriorityRateLimiter,
        RateBurst, RateBurstFn, Request, RequestRateLimiter, RoutingRateLimiter,
        calculator::{MemberCounter, QuotaLogger, cluster_aware_quota},
    },
};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, keys};
use temporal_proto::temporal::api::{
    enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope},
    workflowservice::v1::{
        DescribeActivityExecutionRequest, DescribeNexusOperationExecutionRequest,
        DescribeTaskQueueRequest, GetWorkflowExecutionHistoryRequest,
    },
};
use tonic::metadata::MetadataMap;

use super::telemetry::{downcast, is_internal_poll};
use crate::{
    configs::quotas::{
        ADMIN_PRIORITY, CONCURRENCY_TOKENS, DESCRIBE_TASK_QUEUE_WITH_REACHABILITY,
        EXECUTION_PRIORITY, LOWEST_EXECUTION_PRIORITY, LOWEST_NAMESPACE_REPLICATION_PRIORITY,
        LOWEST_VISIBILITY_PRIORITY, NAMESPACE_REPLICATION_PRIORITY, POLL_ACTIVITY_DESCRIPTION,
        POLL_WORKFLOW_HISTORY, TASK_POLLS, VISIBILITY_PRIORITY, lookup,
    },
    request::ApiRequest,
};

/// Polls get an answer at least this long before their deadline (`CriticalLongPollTimeout`).
const CRITICAL_LONG_POLL_TIMEOUT: Duration = Duration::from_secs(10);

/// These cost no tokens.
const UNLIMITED: [&str; 2] = [
    "/grpc.health.v1.Health/Check",
    "/temporal.server.api.adminservice.v1.AdminService/DeepHealthCheck",
];

/// The number of frontends, to divide cluster-wide limits by.
pub type Members = Arc<dyn MemberCounter>;

pub(super) fn namespace_rate_exceeded() -> ServiceError {
    ServiceError::resource_exhausted(
        ResourceExhaustedCause::RpsLimit,
        ResourceExhaustedScope::Namespace,
        "namespace rate limit exceeded",
    )
}

pub(super) fn namespace_concurrency_exceeded() -> ServiceError {
    ServiceError::resource_exhausted(
        ResourceExhaustedCause::ConcurrentLimit,
        ResourceExhaustedScope::Namespace,
        "namespace concurrent poller limit exceeded",
    )
}

fn host_rate_exceeded() -> ServiceError {
    ServiceError::resource_exhausted(
        ResourceExhaustedCause::RpsLimit,
        ResourceExhaustedScope::System,
        "service rate limit exceeded",
    )
}

/// A limit per namespace: a share of the cluster-wide one, or the one of an instance if there is no
/// cluster-wide limit.
struct NamespaceQuota {
    members: Members,
    instance: Property<i64, Namespace>,
    cluster: Property<i64, Namespace>,
    log: QuotaLogger,
}

impl NamespaceQuota {
    fn get(&self, namespace: &str) -> f64 {
        let quota = cluster_aware_quota(
            Some(&*self.members),
            self.instance.value(namespace),
            self.cluster.value(namespace),
        );
        self.log.observe(namespace, quota)
    }
}

type Table = &'static [(&'static str, u32)];

/// Which APIs share a limit, and their priorities.
#[derive(Clone, Copy)]
struct Category {
    tables: &'static [Table],
    lowest: u32,
}

static EXECUTION: Category = Category {
    tables: &[EXECUTION_PRIORITY, ADMIN_PRIORITY],
    lowest: LOWEST_EXECUTION_PRIORITY,
};
static VISIBILITY: Category = Category {
    tables: &[VISIBILITY_PRIORITY],
    lowest: LOWEST_VISIBILITY_PRIORITY,
};
static NAMESPACE_REPLICATION: Category = Category {
    tables: &[NAMESPACE_REPLICATION_PRIORITY],
    lowest: LOWEST_NAMESPACE_REPLICATION_PRIORITY,
};

impl Category {
    fn limiter(
        self,
        rate_burst: impl RateBurst + 'static,
        operator_ratio: Property<f64, Global>,
    ) -> Arc<dyn RequestRateLimiter> {
        let priority = move |request: &Request| {
            if request.caller_type == caller_type::OPERATOR {
                return OPERATOR_PRIORITY;
            }
            let found = self.tables.iter().find_map(|t| lookup(t, &request.api));
            found.unwrap_or(self.lowest) as i32
        };
        Arc::new(PriorityRateLimiter::with_shared_limit(
            Arc::new(rate_burst),
            move || operator_ratio.get(),
            priority,
            0..=self.lowest as i32,
        ))
    }

    fn per_namespace(
        self,
        quota: NamespaceQuota,
        burst_ratio: Property<f64, Namespace>,
        operator_ratio: Property<f64, Global>,
    ) -> Arc<dyn RequestRateLimiter> {
        let quota = Arc::new(quota);
        Arc::new(MapRequestRateLimiter::per_caller(move |request| {
            let (quota, burst_ratio) = (quota.clone(), burst_ratio.clone());
            let rate_burst = RateBurstFn::for_namespace(
                &request.caller,
                move |namespace| quota.get(namespace),
                move |namespace| burst_ratio.value(namespace),
            );
            self.limiter(rate_burst, operator_ratio.clone())
        }))
    }
}

fn route<const N: usize>(routes: [(Table, &Arc<dyn RequestRateLimiter>); N]) -> RoutingRateLimiter {
    let entries = routes.into_iter().flat_map(|(table, limiter)| {
        table
            .iter()
            .map(|(api, _)| ((*api).to_owned(), limiter.clone()))
    });
    RoutingRateLimiter(entries.collect())
}

/// Limits the rate of requests to this instance.
pub(super) struct HostRateLimit {
    limiter: Box<dyn RequestRateLimiter>,
}

impl HostRateLimit {
    pub fn new(config: &Arc<Collection>, members: Members, metrics: &Handler) -> Self {
        let instance = keys::FRONTEND_RPS.get(config);
        let cluster = keys::FRONTEND_GLOBAL_RPS.get(config);
        let log = QuotaLogger::new("rpc-handler");
        let rate = Arc::new(move || {
            let quota = cluster_aware_quota(Some(&*members), instance.get(), cluster.get());
            log.observe("", quota)
        });
        let reported = {
            let (rate, metrics) = (rate.clone(), metrics.clone());
            move || {
                let rate = rate();
                HOST_RPS_LIMIT.with(&metrics).record(rate);
                rate
            }
        };
        let replication = keys::FRONTEND_NAMESPACE_REPLICATION_INDUCING_AP_IS_RPS.get(config);
        let operator_ratio = keys::OPERATOR_RPS_RATIO.get(config);

        let ratio = || INCOMING_BURST_RATIO;
        let execution = EXECUTION.limiter(
            RateBurstFn::with_ratio(reported, ratio),
            operator_ratio.clone(),
        );
        let visibility = VISIBILITY.limiter(
            RateBurstFn::with_ratio(move || rate(), ratio),
            operator_ratio.clone(),
        );
        let replication = NAMESPACE_REPLICATION.limiter(
            RateBurstFn::with_ratio(move || replication.get() as f64, ratio),
            operator_ratio,
        );
        // Only read at the start, as in Go.
        let admin = if keys::ADMIN_ENABLE_POD_LEVEL_RATE_LIMIT.get(config).get() {
            ADMIN_PRIORITY
        } else {
            &[]
        };
        let limiter = route([
            (EXECUTION_PRIORITY, &execution),
            (VISIBILITY_PRIORITY, &visibility),
            (NAMESPACE_REPLICATION_PRIORITY, &replication),
            (admin, &execution),
        ]);
        Self {
            limiter: Box::new(limiter),
        }
    }

    pub fn check(
        &self,
        method: &str,
        request: &dyn ApiRequest,
        metadata: &MetadataMap,
    ) -> Result<(), ServiceError> {
        if UNLIMITED.contains(&method) {
            return Ok(());
        }
        #[expect(deprecated)]
        let reachability = downcast::<DescribeTaskQueueRequest>(request)
            .is_some_and(|r| r.report_task_reachability);
        let api = if reachability {
            DESCRIBE_TASK_QUEUE_WITH_REACHABILITY
        } else {
            method
        };
        self.check_api(api, metadata)
    }

    pub(super) fn check_api(&self, api: &str, metadata: &MetadataMap) -> Result<(), ServiceError> {
        let caller = headers::get(metadata, headers::CALLER_NAME);
        if self
            .limiter
            .allow(Utc::now(), &rate_request(api, caller, metadata))
        {
            Ok(())
        } else {
            Err(host_rate_exceeded())
        }
    }
}

fn rate_request(api: &str, caller: String, metadata: &MetadataMap) -> Request {
    Request {
        api: api.to_owned(),
        tokens: 1,
        caller,
        caller_type: headers::get(metadata, headers::CALLER_TYPE),
        ..Default::default()
    }
}

/// Limits the rate of requests per namespace.
pub(super) struct NamespaceRateLimit {
    limiter: Box<dyn RequestRateLimiter>,
    polls_wait: Property<bool, Namespace>,
    metrics: Handler,
}

impl NamespaceRateLimit {
    /// Internal frontends have limits of their own.
    pub fn new(
        config: &Arc<Collection>,
        internal: bool,
        members: &Members,
        metrics: &Handler,
    ) -> Self {
        let (execution, visibility, replication) = if internal {
            (
                keys::INTERNAL_FRONTEND_GLOBAL_NAMESPACE_RPS.get(config),
                keys::INTERNAL_FRONTEND_GLOBAL_NAMESPACE_VISIBILITY_RPS.get(config),
                // There is no special limit for these.
                keys::INTERNAL_FRONTEND_GLOBAL_NAMESPACE_RPS.get(config),
            )
        } else {
            (
                keys::FRONTEND_GLOBAL_NAMESPACE_RPS.get(config),
                keys::FRONTEND_GLOBAL_NAMESPACE_VISIBILITY_RPS.get(config),
                keys::FRONTEND_GLOBAL_NAMESPACE_NAMESPACE_REPLICATION_INDUCING_AP_IS_RPS
                    .get(config),
            )
        };
        let quota = |instance, cluster, name| NamespaceQuota {
            members: members.clone(),
            instance,
            cluster,
            log: QuotaLogger::new(name),
        };
        let operator_ratio = keys::OPERATOR_RPS_RATIO.get(config);
        let execution = EXECUTION.per_namespace(
            quota(
                keys::FRONTEND_MAX_NAMESPACE_RPS_PER_INSTANCE.get(config),
                execution,
                "rpc-handler",
            ),
            keys::FRONTEND_MAX_NAMESPACE_BURST_RATIO_PER_INSTANCE.get(config),
            operator_ratio.clone(),
        );
        let visibility = VISIBILITY.per_namespace(
            quota(
                keys::FRONTEND_MAX_NAMESPACE_VISIBILITY_RPS_PER_INSTANCE.get(config),
                visibility,
                "visibility-handler",
            ),
            keys::FRONTEND_MAX_NAMESPACE_VISIBILITY_BURST_RATIO_PER_INSTANCE.get(config),
            operator_ratio.clone(),
        );
        let replication = NAMESPACE_REPLICATION.per_namespace(
            quota(
                keys::FRONTEND_MAX_NAMESPACE_NAMESPACE_REPLICATION_INDUCING_AP_IS_RPS_PER_INSTANCE
                    .get(config),
                replication,
                "namespace-replication",
            ),
            keys::FRONTEND_MAX_NAMESPACE_NAMESPACE_REPLICATION_INDUCING_AP_IS_BURST_RATIO_PER_INSTANCE
                .get(config),
            operator_ratio,
        );
        Self {
            // Without the admin APIs.
            limiter: Box::new(route([
                (EXECUTION_PRIORITY, &execution),
                (VISIBILITY_PRIORITY, &visibility),
                (NAMESPACE_REPLICATION_PRIORITY, &replication),
            ])),
            polls_wait: keys::POLL_WAIT_FOR_NAMESPACE_RATE_LIMIT_TOKEN.get(config),
            metrics: metrics.clone(),
        }
    }

    /// Requests without a known namespace are not limited.
    pub async fn check(
        &self,
        method: &str,
        request: &dyn ApiRequest,
        namespace: &str,
        metadata: &MetadataMap,
        deadline: Option<DateTime<Utc>>,
    ) -> Result<(), ServiceError> {
        if namespace.is_empty() {
            return Ok(());
        }
        let api = match long_poll(request) {
            Some(LongPoll::History(true)) => POLL_WORKFLOW_HISTORY,
            Some(LongPoll::Activity(true)) => POLL_ACTIVITY_DESCRIPTION,
            _ => method,
        };
        let tokens = rate_request(api, namespace.to_owned(), metadata);
        if self.limiter.allow(Utc::now(), &tokens) {
            return Ok(());
        }
        if !TASK_POLLS.contains(&method) || !self.polls_wait.value(namespace) {
            return Err(namespace_rate_exceeded());
        }

        let start = Utc::now();
        if deadline.is_some_and(|d| clock::sub(d, start) <= CRITICAL_LONG_POLL_TIMEOUT) {
            return Err(namespace_rate_exceeded());
        }
        let deadline = deadline.map(|d| clock::add(d, -CRITICAL_LONG_POLL_TIMEOUT));
        let result = self.limiter.wait(&tokens, deadline).await;
        NAMESPACE_RATE_LIMIT_WAIT_LATENCY
            .with(&self.metrics)
            .record_with(
                clock::sub(Utc::now(), start),
                &[tags::namespace(namespace), tags::operation(api)],
            );
        result.map_err(|_| namespace_rate_exceeded())
    }
}

/// APIs that only wait if the request says so, and whether it does.
enum LongPoll {
    History(bool),
    Activity(bool),
    NexusOperation(bool),
}

fn long_poll(request: &dyn ApiRequest) -> Option<LongPoll> {
    if let Some(r) = downcast::<GetWorkflowExecutionHistoryRequest>(request) {
        Some(LongPoll::History(r.wait_new_event))
    } else if let Some(r) = downcast::<DescribeActivityExecutionRequest>(request) {
        Some(LongPoll::Activity(!r.long_poll_token.is_empty()))
    } else {
        downcast::<DescribeNexusOperationExecutionRequest>(request)
            .map(|r| LongPoll::NexusOperation(!r.long_poll_token.is_empty()))
    }
}

type CounterKey = (String, &'static str, bool);

/// Limits how many long-running requests of one API a namespace has in progress.
pub(super) struct ConcurrencyLimit {
    quota: NamespaceQuota,
    /// For the workers of the server, so that others cannot take their slots.
    internal_quota: NamespaceQuota,
    counters: Mutex<HashMap<CounterKey, Arc<AtomicI32>>>,
}

/// Counts a request until it is dropped.
pub(super) struct Slot {
    counter: Arc<AtomicI32>,
    tokens: i32,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.tokens, Ordering::Relaxed);
    }
}

impl ConcurrencyLimit {
    pub fn new(config: &Arc<Collection>, members: &Members) -> Self {
        let quota = |instance, cluster| NamespaceQuota {
            members: members.clone(),
            instance,
            cluster,
            log: QuotaLogger::new("long-poll-handler"),
        };
        Self {
            quota: quota(
                keys::FRONTEND_MAX_CONCURRENT_LONG_RUNNING_REQUESTS_PER_INSTANCE.get(config),
                keys::FRONTEND_GLOBAL_MAX_CONCURRENT_LONG_RUNNING_REQUESTS.get(config),
            ),
            internal_quota: quota(
                keys::FRONTEND_INTERNAL_PER_NS_MAX_CONCURRENT_LONG_RUNNING_REQUESTS_PER_INSTANCE
                    .get(config),
                keys::FRONTEND_GLOBAL_INTERNAL_PER_NS_MAX_CONCURRENT_LONG_RUNNING_REQUESTS
                    .get(config),
            ),
            counters: Mutex::default(),
        }
    }

    /// The request counts until the slot is dropped. There is none for APIs without a limit.
    pub fn enter(
        &self,
        method: &'static str,
        request: &dyn ApiRequest,
        namespace: &str,
        metrics: &Handler,
    ) -> Result<Option<Slot>, ServiceError> {
        let tokens = lookup(CONCURRENCY_TOKENS, method).unwrap_or(0) as i32;
        let waits = match long_poll(request) {
            Some(
                LongPoll::History(waits)
                | LongPoll::Activity(waits)
                | LongPoll::NexusOperation(waits),
            ) => waits,
            None => true,
        };
        if tokens == 0 || !waits {
            return Ok(None);
        }

        let internal = is_internal_poll(request);
        let counter = {
            let mut counters = self.counters.lock().unwrap_or_else(PoisonError::into_inner);
            counters
                .entry((namespace.to_owned(), method, internal))
                .or_default()
                .clone()
        };
        let count = counter.fetch_add(tokens, Ordering::Relaxed) + tokens;
        let slot = Slot { counter, tokens };
        let quota = if internal {
            &self.internal_quota
        } else {
            SERVICE_PENDING_REQUESTS
                .with(metrics)
                .record(f64::from(count));
            &self.quota
        };
        if f64::from(count) > quota.get(namespace) {
            return Err(namespace_concurrency_exceeded());
        }
        Ok(Some(slot))
    }
}

#[cfg(test)]
mod tests;
