//! The cases of `rate_limit_test.go`, `namespace_rate_limit_test.go` and
//! `concurrent_request_limit_test.go`.

use temporal_common::{
    metrics::{Capture, RecordedValue},
    primitives::{PER_NS_WORKER_TASK_QUEUE, WORKER_CONTROLLER_PER_NS_WORKER_TASK_QUEUE},
    quotas::{Reservation, WaitError},
};
use temporal_proto::temporal::api::{
    enums::v1::TaskQueueKind,
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{
        DescribeNamespaceRequest, PollActivityTaskQueueRequest, PollNexusTaskQueueRequest,
        PollWorkflowTaskQueueRequest, StartWorkflowExecutionRequest,
    },
};

use super::*;
use crate::chain::testing::{NAMESPACE, START, config, members};

const POLL_WORKFLOW: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue";
const POLL_ACTIVITY: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/PollActivityTaskQueue";
const POLL_NEXUS: &str = "/temporal.api.workflowservice.v1.WorkflowService/PollNexusTaskQueue";
const HISTORY: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory";
const ACTIVITY: &str = "/temporal.api.workflowservice.v1.WorkflowService/DescribeActivityExecution";
const NEXUS: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/DescribeNexusOperationExecution";

/// Has a token after some time, or never.
struct FakeLimiter {
    allows: bool,
    waits: Option<std::time::Duration>,
    seen: Arc<Mutex<Vec<&'static str>>>,
}

#[async_trait::async_trait]
impl RequestRateLimiter for FakeLimiter {
    fn allow(&self, _: DateTime<Utc>, _: &Request) -> bool {
        self.seen.lock().unwrap().push("allow");
        self.allows
    }

    fn reserve(&self, _: DateTime<Utc>, _: &Request) -> Reservation {
        unreachable!()
    }

    async fn wait(&self, _: &Request, deadline: Option<DateTime<Utc>>) -> Result<(), WaitError> {
        self.seen.lock().unwrap().push("wait");
        let left = deadline.map(|d| (d - Utc::now()).to_std().unwrap_or_default());
        match (self.waits, left) {
            (Some(wait), left) if left.is_none_or(|left| wait <= left) => {
                tokio::time::sleep(wait).await;
                Ok(())
            }
            (_, Some(left)) => {
                tokio::time::sleep(left).await;
                Err(WaitError::WouldExceedDeadline(1))
            }
            _ => std::future::pending().await,
        }
    }
}

/// The result of a request, and what the limiter was asked.
async fn limited(
    method: &str,
    allows: bool,
    waits: Option<u64>,
    polls_wait: bool,
    timeout: Option<i64>,
) -> (Result<(), ServiceError>, Vec<&'static str>) {
    let seen = Arc::<Mutex<Vec<_>>>::default();
    let limit = NamespaceRateLimit {
        limiter: Box::new(FakeLimiter {
            allows,
            waits: waits.map(std::time::Duration::from_secs),
            seen: seen.clone(),
        }),
        polls_wait: Property::fixed(polls_wait),
        metrics: Handler::noop(),
    };
    let deadline = timeout.map(|ms| clock::add(Utc::now(), Duration::from_millis(ms)));
    let result = limit
        .check(
            method,
            &PollWorkflowTaskQueueRequest::default(),
            NAMESPACE,
            &MetadataMap::new(),
            deadline,
        )
        .await;
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    (result, seen)
}

#[tokio::test(start_paused = true)]
async fn polls_can_wait_for_a_token() {
    let busy = Err(namespace_rate_exceeded());
    let critical = CRITICAL_LONG_POLL_TIMEOUT.as_millis();

    let result = limited(POLL_WORKFLOW, true, None, true, None).await;
    assert_eq!(result, (Ok(()), vec!["allow"]));
    let result = limited(POLL_WORKFLOW, false, Some(1), true, None).await;
    assert_eq!(result, (Ok(()), vec!["allow", "wait"]));
    let result = limited(POLL_WORKFLOW, false, None, true, Some(critical + 2000)).await;
    assert_eq!(result, (busy.clone(), vec!["allow", "wait"]));
    let result = limited(POLL_WORKFLOW, false, Some(0), true, Some(critical - 1)).await;
    assert_eq!(result, (busy.clone(), vec!["allow"]));

    let result = limited(POLL_WORKFLOW, false, Some(0), false, None).await;
    assert_eq!(result, (busy.clone(), vec!["allow"]));
    let result = limited(START, false, Some(0), true, None).await;
    assert_eq!(result, (busy, vec!["allow"]));
    let result = limited(START, true, None, true, None).await;
    assert_eq!(result, (Ok(()), vec!["allow"]));
}

#[tokio::test]
async fn limits_namespaces_separately() {
    let config = config(&[
        (
            keys::FRONTEND_MAX_NAMESPACE_RPS_PER_INSTANCE.key(),
            1.into(),
        ),
        (
            keys::FRONTEND_MAX_NAMESPACE_BURST_RATIO_PER_INSTANCE.key(),
            1.0.into(),
        ),
        (
            keys::FRONTEND_MAX_NAMESPACE_VISIBILITY_RPS_PER_INSTANCE.key(),
            0.into(),
        ),
    ]);
    let limit = NamespaceRateLimit::new(&config, false, &members(1), &Handler::noop());
    let check = async |method: &str, namespace: &str| {
        let request = StartWorkflowExecutionRequest::default();
        limit
            .check(method, &request, namespace, &MetadataMap::new(), None)
            .await
            .is_ok()
    };
    assert!(check(START, "a").await);
    assert!(!check(START, "a").await);
    assert!(check(START, "b").await);
    let list = "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions";
    // Even a limit of zero has a burst of one, as in Go.
    assert!(check(list, "c").await);
    assert!(!check(list, "c").await);
    // Other APIs have their own limit.
    assert!(check(START, "c").await);
    for _ in 0..3 {
        assert!(check(START, "").await);
    }
}

#[test]
fn limits_the_host() {
    let host = |rps: i64| {
        let config = config(&[(keys::FRONTEND_RPS.key(), rps.into())]);
        HostRateLimit::new(&config, members(1), &Handler::noop())
    };
    let check = |limit: &HostRateLimit, method: &str| {
        let request = StartWorkflowExecutionRequest::default();
        limit.check(method, &request, &MetadataMap::new())
    };
    assert_eq!(check(&host(100), START), Ok(()));
    assert_eq!(check(&host(0), START), Err(host_rate_exceeded()));
    for method in UNLIMITED {
        assert_eq!(check(&host(0), method), Ok(()));
    }
}

struct Quota {
    instance: i64,
    cluster: i64,
}

fn concurrency(quota: Quota, internal: Quota, count: usize) -> ConcurrencyLimit {
    let config = config(&[
        (
            keys::FRONTEND_MAX_CONCURRENT_LONG_RUNNING_REQUESTS_PER_INSTANCE.key(),
            quota.instance.into(),
        ),
        (
            keys::FRONTEND_GLOBAL_MAX_CONCURRENT_LONG_RUNNING_REQUESTS.key(),
            quota.cluster.into(),
        ),
        (
            keys::FRONTEND_INTERNAL_PER_NS_MAX_CONCURRENT_LONG_RUNNING_REQUESTS_PER_INSTANCE.key(),
            internal.instance.into(),
        ),
        (
            keys::FRONTEND_GLOBAL_INTERNAL_PER_NS_MAX_CONCURRENT_LONG_RUNNING_REQUESTS.key(),
            internal.cluster.into(),
        ),
    ]);
    ConcurrencyLimit::new(&config, &members(count))
}

const NONE: Quota = Quota {
    instance: 0,
    cluster: 0,
};

#[test]
fn limits_long_polls() {
    let poll = PollWorkflowTaskQueueRequest::default();
    let describe = DescribeNamespaceRequest::default();
    let history = |wait_new_event| GetWorkflowExecutionHistoryRequest {
        wait_new_event,
        ..Default::default()
    };
    let activity = |token: &'static str| DescribeActivityExecutionRequest {
        long_poll_token: token.into(),
        ..Default::default()
    };
    let nexus = |token: &'static str| DescribeNexusOperationExecutionRequest {
        long_poll_token: token.into(),
        ..Default::default()
    };
    let describe_namespace = "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace";
    let cases: [(&'static str, &dyn ApiRequest, i64, i64, usize, bool); 11] = [
        (POLL_WORKFLOW, &poll, 2, 4, 2, false),
        (POLL_WORKFLOW, &poll, 2, 4, 3, true),
        (POLL_WORKFLOW, &poll, 3, 4, 3, true),
        (POLL_WORKFLOW, &poll, 3, 0, 3, false),
        (describe_namespace, &describe, 2, 4, 3, false),
        (HISTORY, &history(true), 2, 4, 3, true),
        (HISTORY, &history(false), 2, 4, 3, false),
        (ACTIVITY, &activity("token"), 2, 4, 3, true),
        (ACTIVITY, &activity(""), 2, 4, 3, false),
        (NEXUS, &nexus("token"), 2, 4, 3, true),
        (NEXUS, &nexus(""), 2, 4, 3, false),
    ];
    for (i, (method, request, instance, cluster, requests, exceeded)) in
        cases.into_iter().enumerate()
    {
        let limit = concurrency(Quota { instance, cluster }, NONE, 2);
        let enter = || limit.enter(method, request, NAMESPACE, &Handler::noop());
        let slots: Vec<_> = (1..requests).map(|_| enter().unwrap()).collect();
        assert_eq!(enter().is_err(), exceeded, "case {i}");
        drop(slots);
        assert!(enter().is_ok(), "case {i}");
    }
}

fn queue(name: &str, kind: TaskQueueKind, normal_name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.into(),
        kind: kind.into(),
        normal_name: normal_name.into(),
    })
}

#[test]
fn recognizes_polls_of_the_server() {
    let named = |name| queue(name, TaskQueueKind::Unspecified, "");
    let workflow = |task_queue| PollWorkflowTaskQueueRequest {
        task_queue,
        ..Default::default()
    };
    let activity = |name| PollActivityTaskQueueRequest {
        task_queue: named(name),
        ..Default::default()
    };
    let nexus = |name| PollNexusTaskQueueRequest {
        task_queue: named(name),
        ..Default::default()
    };
    let internal = PER_NS_WORKER_TASK_QUEUE;
    let (sticky, normal) = (TaskQueueKind::Sticky, TaskQueueKind::Normal);
    let cases: [(&'static str, &dyn ApiRequest, bool); 12] = [
        (POLL_WORKFLOW, &workflow(named(internal)), true),
        (POLL_ACTIVITY, &activity(internal), true),
        (POLL_NEXUS, &nexus(internal), true),
        (POLL_ACTIVITY, &activity("regular-tq"), false),
        (POLL_NEXUS, &nexus("regular-tq"), false),
        (
            POLL_ACTIVITY,
            &activity(WORKER_CONTROLLER_PER_NS_WORKER_TASK_QUEUE),
            true,
        ),
        (POLL_NEXUS, &nexus("temporal-sys-per-ns-custom-tq"), true),
        (
            POLL_WORKFLOW,
            &workflow(queue("regular-sticky-tq", sticky, internal)),
            true,
        ),
        (
            POLL_WORKFLOW,
            &workflow(queue(internal, sticky, "regular-tq")),
            false,
        ),
        (POLL_WORKFLOW, &workflow(queue(internal, sticky, "")), true),
        (
            POLL_WORKFLOW,
            &workflow(queue("regular-tq", normal, internal)),
            false,
        ),
        (POLL_WORKFLOW, &workflow(None), false),
    ];
    for (i, (method, request, is_internal)) in cases.into_iter().enumerate() {
        let one = Quota {
            instance: 1,
            cluster: 0,
        };
        let limit = concurrency(one, NONE, 1);
        let capture = Arc::new(Capture::default());
        let result = limit.enter(method, request, NAMESPACE, &capture.handler());
        let pending: Vec<_> = capture
            .named("service_pending_requests")
            .into_iter()
            .map(|r| r.value)
            .collect();
        if is_internal {
            assert_eq!(result.err(), Some(namespace_concurrency_exceeded()));
            assert_eq!(pending, [], "case {i}");
        } else {
            assert!(result.is_ok(), "case {i}");
            assert_eq!(pending, [RecordedValue::Gauge(1.0)], "case {i}");
        }
    }
}

#[test]
fn polls_of_the_server_have_their_own_quota() {
    let quota = |instance, cluster| Quota { instance, cluster };
    for (regular, internal, limits) in [
        (quota(1, 0), quota(2, 0), [1, 2]),
        (quota(5, 4), quota(5, 2), [2, 1]),
    ] {
        let limit = concurrency(regular, internal, 2);
        let mut slots = Vec::new();
        for (name, count) in ["regular-tq", PER_NS_WORKER_TASK_QUEUE].iter().zip(limits) {
            let task_queue = queue(name, TaskQueueKind::Unspecified, "");
            let request = PollWorkflowTaskQueueRequest {
                task_queue: task_queue.clone(),
                ..Default::default()
            };
            let activity = PollActivityTaskQueueRequest {
                task_queue,
                ..Default::default()
            };
            let noop = Handler::noop();
            for _ in 0..count {
                slots.push(limit.enter(POLL_WORKFLOW, &request, NAMESPACE, &noop));
            }
            assert!(slots.iter().all(Result::is_ok));
            let result = limit.enter(POLL_WORKFLOW, &request, NAMESPACE, &noop);
            assert_eq!(result.err(), Some(namespace_concurrency_exceeded()));
            // Other APIs and namespaces count separately.
            slots.push(limit.enter(POLL_ACTIVITY, &activity, NAMESPACE, &noop));
            slots.push(limit.enter(POLL_WORKFLOW, &request, "other", &noop));
            assert!(slots.iter().all(Result::is_ok));
        }
    }
}
