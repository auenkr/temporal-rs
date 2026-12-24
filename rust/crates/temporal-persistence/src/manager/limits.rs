//! Limits on the requests to the database, by priority (`client/quotas.go`).

use std::sync::Arc;

use chrono::Utc;
use temporal_common::headers::{CALLER_NAME_SYSTEM, CallerInfo, caller_type};
use temporal_common::metrics::Handler;
use temporal_common::quotas::{
    DynamicRateLimiter, ForRequests, MapRequestRateLimiter, MultiRequestRateLimiter,
    OPERATOR_PRIORITY, PriorityRateLimiter, RateBurstFn, Request, RequestRateLimiter, Unlimited,
};
use temporal_dynamicconfig::keys::DynamicRateLimitingParams;
use temporal_dynamicconfig::{Global, Property};
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};

use super::calls::Call;
use super::health::{HealthRateLimiter, HealthSignals};
use crate::error::{PersistenceError, Result};

pub type Rate = Arc<dyn Fn() -> f64 + Send + Sync>;
pub type NamespaceRate = Arc<dyn Fn(&str) -> f64 + Send + Sync>;

/// Limits in requests per second. They are read again while the limiter is used.
#[derive(Clone)]
pub struct LimitOptions {
    pub max_qps: Rate,
    /// By namespace name. 0 or less stands for `max_qps`.
    pub namespace_max_qps: Option<NamespaceRate>,
    pub shard_namespace_max_qps: Option<NamespaceRate>,
    /// The share of a limit that requests of operators may use.
    pub operator_ratio: Rate,
    pub burst_ratio: Rate,
    pub dynamic: Property<DynamicRateLimitingParams, Global>,
}

pub struct PersistenceLimits {
    system: MultiRequestRateLimiter,
    namespace: MapRequestRateLimiter<String>,
    shard: MapRequestRateLimiter<(String, i32)>,
}

const PRIORITIES: std::ops::RangeInclusive<i32> = OPERATOR_PRIORITY..=6;

/// Go's `RequestPriorityFn`. Less is more important.
fn priority(request: &Request) -> i32 {
    match request.caller_type.as_str() {
        caller_type::OPERATOR => OPERATOR_PRIORITY,
        caller_type::BACKGROUND_HIGH => background_priority(&request.api).unwrap_or(4),
        caller_type::BACKGROUND_LOW => background_priority(&request.api).unwrap_or(5),
        caller_type::PREEMPTABLE => 6,
        caller_type::API => match request.initiation.as_str() {
            "StartWorkflowExecution"
            | "SignalWithStartWorkflowExecution"
            | "SignalWorkflowExecution"
            | "RequestCancelWorkflowExecution"
            | "TerminateWorkflowExecution"
            | "GetWorkflowExecutionHistory"
            | "UpdateWorkflowExecution" => 1,
            _ => 2,
        },
        _ => 2,
    }
}

fn background_priority(api: &str) -> Option<i32> {
    match api {
        "GetOrCreateShard"
        | "UpdateShard"
        // Needed to save the progress of queues.
        | "RangeCompleteHistoryTaskstransfer"
        | "RangeCompleteHistoryTaskstimer"
        | "RangeCompleteHistoryTasksvisibility" => Some(1),
        // A busy namespace must not keep the tasks of others from being loaded.
        "GetHistoryTaskstransfer" | "GetHistoryTaskstimer" | "GetHistoryTasksvisibility" => Some(3),
        _ => None,
    }
}

fn by_priority(
    limiter: impl Fn(Rate) -> Arc<dyn RequestRateLimiter>,
    rate: &Rate,
    operator: &Rate,
) -> PriorityRateLimiter {
    let limiters = PRIORITIES.map(|p| {
        let rate = rate.clone();
        let rate = if p == OPERATOR_PRIORITY {
            let ratio = operator.clone();
            Arc::new(move || ratio() * rate()) as Rate
        } else {
            rate
        };
        (p, limiter(rate))
    });
    PriorityRateLimiter::new(priority, limiters.collect())
}

fn rate_burst(rate: Rate, burst_ratio: &Rate) -> RateBurstFn {
    let burst_ratio = burst_ratio.clone();
    RateBurstFn::with_ratio(move || rate(), move || burst_ratio())
}

impl LimitOptions {
    fn fixed(&self, rate: &Rate) -> PriorityRateLimiter {
        by_priority(
            |rate| {
                let limits = rate_burst(rate, &self.burst_ratio);
                Arc::new(ForRequests(DynamicRateLimiter::new(limits)))
            },
            rate,
            &self.operator_ratio,
        )
    }

    /// The limit of one namespace, or `max_qps` if it has none.
    fn for_namespace(
        &self,
        limit: &Option<NamespaceRate>,
        request: &Request,
    ) -> Arc<dyn RequestRateLimiter> {
        let (limit, max_qps) = (limit.clone(), self.max_qps.clone());
        let namespace = request.caller.clone();
        let rate: Rate = Arc::new(move || match limit.as_ref().map(|l| l(&namespace)) {
            Some(rate) if rate > 0.0 => rate,
            _ => max_qps(),
        });
        Arc::new(self.fixed(&rate))
    }
}

fn has_caller(request: &Request) -> bool {
    !request.caller.is_empty() && request.caller != CALLER_NAME_SYSTEM
}

impl PersistenceLimits {
    /// `None` if `max_qps` is 0 or less, which turns all limits off until the next start.
    pub fn new(
        options: LimitOptions,
        signals: Option<Arc<HealthSignals>>,
        metrics: &Handler,
    ) -> Option<Self> {
        if (options.max_qps)() <= 0.0 {
            return None;
        }
        let adaptive = by_priority(
            |rate| {
                Arc::new(HealthRateLimiter::new(
                    signals.clone(),
                    options.dynamic.clone(),
                    rate_burst(rate, &options.burst_ratio),
                    metrics.clone(),
                ))
            },
            &options.max_qps,
            &options.operator_ratio,
        );
        let system = MultiRequestRateLimiter::new(vec![
            Arc::new(adaptive),
            Arc::new(options.fixed(&options.max_qps)),
        ]);
        let for_shards = options.clone();
        Some(Self {
            system,
            namespace: MapRequestRateLimiter::per_caller(move |request| {
                if has_caller(request) {
                    options.for_namespace(&options.namespace_max_qps, request)
                } else {
                    Arc::new(Unlimited)
                }
            }),
            shard: MapRequestRateLimiter::new(
                |request| (request.caller.clone(), request.caller_segment),
                move |request| {
                    if has_caller(request) && request.caller_segment > 0 {
                        for_shards.for_namespace(&for_shards.shard_namespace_max_qps, request)
                    } else {
                        Arc::new(Unlimited)
                    }
                },
            ),
        })
    }

    pub(super) fn admit(&self, call: &Call<'_>, caller: CallerInfo) -> Result<()> {
        use ResourceExhaustedScope as Scope;
        let request = Request {
            api: call.api().into_owned(),
            tokens: 1,
            caller: caller.name,
            caller_type: caller.kind,
            // Go's `CallerSegmentMissing`.
            caller_segment: call.shard_id.unwrap_or(-1),
            initiation: caller.origin,
        };
        let now = Utc::now();
        // Narrow limits first, so that a refused request does not use up tokens of others.
        let (scope, msg) = if !self.shard.allow(now, &request) {
            let msg = "Namespace Per-Shard Persistence Max QPS Reached.";
            (Scope::Namespace, msg)
        } else if !self.namespace.allow(now, &request) {
            (Scope::Namespace, "Namespace Persistence Max QPS Reached.")
        } else if !self.system.allow(now, &request) {
            (Scope::System, "System Persistence Max QPS Reached.")
        } else {
            return Ok(());
        };
        Err(PersistenceError::ResourceExhausted {
            cause: ResourceExhaustedCause::PersistenceLimit,
            scope,
            msg: msg.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use temporal_dynamicconfig::Collection;
    use temporal_dynamicconfig::keys::HISTORY_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS;

    use super::*;
    use crate::tasks::Category;

    fn limits(max: f64, namespace: f64, shard: f64) -> PersistenceLimits {
        let options = LimitOptions {
            max_qps: Arc::new(move || max),
            namespace_max_qps: Some(Arc::new(move |_| namespace)),
            shard_namespace_max_qps: Some(Arc::new(move |_| shard)),
            operator_ratio: Arc::new(|| 0.5),
            burst_ratio: Arc::new(|| 1.0),
            dynamic: HISTORY_PERSISTENCE_DYNAMIC_RATE_LIMITING_PARAMS.get(&Collection::noop()),
        };
        PersistenceLimits::new(options, None, &Handler::noop()).unwrap()
    }

    /// The error after `n` allowed calls.
    fn refusal(
        limits: &PersistenceLimits,
        call: Call<'_>,
        caller: &CallerInfo,
        n: usize,
    ) -> String {
        for i in 0..n {
            let result = limits.admit(&call, caller.clone());
            assert_eq!(result, Ok(()), "call {i}");
        }
        limits.admit(&call, caller.clone()).unwrap_err().to_string()
    }

    fn api(namespace: &str) -> CallerInfo {
        CallerInfo::new(namespace, caller_type::API, "")
    }

    #[test]
    fn the_narrowest_limit_decides() {
        let call = Call::new("UpdateShard").shard(1);
        let system = "System Persistence Max QPS Reached.";
        let namespace = "Namespace Persistence Max QPS Reached.";
        let shard = "Namespace Per-Shard Persistence Max QPS Reached.";
        assert_eq!(refusal(&limits(3.0, 9.0, 9.0), call, &api("a"), 3), system);
        assert_eq!(
            refusal(&limits(9.0, 3.0, 9.0), call, &api("a"), 3),
            namespace
        );
        assert_eq!(refusal(&limits(9.0, 9.0, 3.0), call, &api("a"), 3), shard);
        // Without a shard.
        let call = Call::new("GetNamespace");
        assert_eq!(
            refusal(&limits(5.0, 0.0, 3.0), call, &api("a"), 5),
            namespace
        );
        // The system has no limit as a namespace.
        let background = CallerInfo::system(caller_type::BACKGROUND_HIGH);
        assert_eq!(
            refusal(&limits(5.0, 2.0, 2.0), call, &background, 5),
            system
        );
        assert_eq!(
            refusal(&limits(5.0, 2.0, 2.0), call, &CallerInfo::default(), 5),
            system
        );
        let operator = CallerInfo::system(caller_type::OPERATOR);
        assert_eq!(refusal(&limits(8.0, 0.0, 0.0), call, &operator, 4), system);
    }

    #[test]
    fn namespaces_and_shards_have_separate_limits() {
        let limits = limits(100.0, 3.0, 2.0);
        refusal(&limits, Call::new("UpdateShard").shard(1), &api("a"), 2);
        refusal(&limits, Call::new("UpdateShard").shard(2), &api("a"), 1);
        refusal(&limits, Call::new("UpdateShard").shard(1), &api("b"), 2);
    }

    #[test]
    fn priorities() {
        let of = |call: Call<'_>, kind: &str, origin: &str| {
            priority(&Request {
                api: call.api().into_owned(),
                caller_type: kind.into(),
                initiation: origin.into(),
                ..Default::default()
            })
        };
        let get = Call::new("GetWorkflowExecution");
        let load = Call::new("GetHistoryTasks").category(Category::TIMER);
        let load_other = Call::new("GetHistoryTasks").category(Category::ARCHIVAL);
        let complete = Call::new("RangeCompleteHistoryTasks").category(Category::TRANSFER);
        assert_eq!(of(get, caller_type::OPERATOR, ""), 0);
        assert_eq!(of(get, caller_type::API, "StartWorkflowExecution"), 1);
        assert_eq!(of(get, caller_type::API, "PollWorkflowTaskQueue"), 2);
        assert_eq!(of(get, "", "StartWorkflowExecution"), 2);
        assert_eq!(of(complete, caller_type::BACKGROUND_LOW, ""), 1);
        assert_eq!(of(load, caller_type::BACKGROUND_HIGH, ""), 3);
        assert_eq!(of(load_other, caller_type::BACKGROUND_HIGH, ""), 4);
        assert_eq!(of(get, caller_type::BACKGROUND_LOW, ""), 5);
        assert_eq!(of(load, caller_type::PREEMPTABLE, ""), 6);
    }
}
