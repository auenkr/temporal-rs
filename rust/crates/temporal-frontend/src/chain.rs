//! What happens to every request before and after its handler: the unary interceptors of
//! `service/frontend/fx.go`, in the same order.
//!
//! [`Chain::run`] is the outermost part. It calls [`Chain::redirect`], which calls [`Chain::serve`]
//! if this cluster shall answer the request. `doc/memory/frontend.md` lists the interceptors.

mod limits;
mod namespaces;
mod nexus;
pub use nexus::NexusAdmission;
mod redirect;
mod sdk_versions;
mod telemetry;

use std::{
    any::Any,
    marker::PhantomData,
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use temporal_common::{
    api::{self, Polling},
    authorization::{CallTarget, Claims, Gate},
    backoff::{self, policies},
    clock,
    enums::GoEnum,
    error::{ErrorKind, ServiceError, code_name},
    farm,
    go::Duration,
    headers::{self, CallerInfo, caller_type},
    log::tags as log_tags,
    metrics::{
        Handler,
        defs::{
            HANDOVER_WAIT_LATENCY, OPERATION_COUNTER, RESOURCE_EXHAUSTED_RETRY_DELAY_FLOOR_COUNTER,
            SERVICE_LATENCY, SERVICE_LATENCY_NO_USER_LATENCY, SERVICE_PANIC, SERVICE_REQUESTS,
        },
        tags,
    },
};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, keys};
use temporal_namespace::Registry;
use temporal_rpc::client::Connection;
use tonic::{
    Code, Extensions, Request, Response, Status, client::Grpc, codegen::http::uri::PathAndQuery,
    metadata::MetadataMap,
};
use tonic_prost::ProstCodec;

pub use limits::Members;
pub use redirect::RemoteFrontends;

use crate::{
    configs::quotas::is_operation,
    request::ApiRequest,
    routing::{RoutingKey, routing_key},
};
use limits::{
    ConcurrencyLimit, HostRateLimit, NamespaceRateLimit, namespace_concurrency_exceeded,
    namespace_rate_exceeded,
};
use namespaces::Namespaces;
use redirect::Policy;
use sdk_versions::SdkVersions;
use telemetry::Failure;

/// `ResourceExhausted` errors have these in the metadata of the response.
pub const RESOURCE_EXHAUSTED_CAUSE: &str = "x-resource-exhausted-cause";
pub const RESOURCE_EXHAUSTED_SCOPE: &str = "x-resource-exhausted-scope";

const TRUNCATED: &str = "... <truncated>";
/// The limit for messages between services.
const MAX_REMOTE_MESSAGE_SIZE: usize = 128 * 1024 * 1024;

/// The certificate that a client authenticated with. The server puts it into the extensions of
/// requests.
#[derive(Clone, Debug)]
pub struct ClientCertificate(pub Arc<[u8]>);

/// What the chain knows about a request. Handlers find it in the extensions.
#[derive(Clone)]
pub struct RequestInfo {
    /// The full method name.
    pub method: &'static str,
    /// Empty if the request has no namespace.
    pub namespace: String,
    pub routing_key: RoutingKey,
    pub deadline: Option<DateTime<Utc>>,
    /// Has the tags `operation` and `namespace`.
    pub metrics: Handler,
    pub claims: Option<Claims>,
}

/// A request on its way through the chain.
struct Call {
    method: &'static str,
    metadata: MetadataMap,
    extensions: Extensions,
    deadline: Option<DateTime<Utc>>,
    routing_key: RoutingKey,
    namespace: Result<String, ServiceError>,
    claims: Option<Claims>,
}

impl Call {
    /// Empty if there is no namespace or it does not exist.
    fn namespace(&self) -> &str {
        self.namespace.as_deref().unwrap_or_default()
    }

    fn remaining(&self) -> Option<std::time::Duration> {
        self.deadline.map(|d| clock::sub(d, Utc::now()).to_std())
    }
}

struct Reply {
    /// The response message.
    message: Box<dyn Any + Send + Sync>,
    metadata: MetadataMap,
}

/// Executes requests of one API.
#[async_trait]
trait Invoke: Send + Sync {
    async fn local(
        &self,
        request: &dyn ApiRequest,
        metadata: MetadataMap,
        extensions: Extensions,
    ) -> Result<Reply, ServiceError>;

    async fn remote(
        &self,
        channel: Connection,
        method: &'static str,
        request: &dyn ApiRequest,
        metadata: MetadataMap,
        timeout: Option<std::time::Duration>,
    ) -> Result<Reply, ServiceError>;
}

/// What the chain needs from the server.
pub struct Options {
    pub config: Arc<Collection>,
    pub registry: Arc<Registry>,
    pub current_cluster: String,
    /// `dcRedirectionPolicy.policy`
    pub redirection_policy: String,
    pub remote: Arc<dyn RemoteFrontends>,
    pub gate: Gate,
    /// All running frontends of the same role.
    pub members: Members,
    /// Whether this is the internal frontend.
    pub internal: bool,
    pub metrics: Handler,
}

pub struct Chain {
    metrics: Handler,
    namespaces: Namespaces,
    gate: Gate,
    policy: Policy,
    remote: Arc<dyn RemoteFrontends>,
    healthy: AtomicBool,
    concurrency: ConcurrencyLimit,
    namespace_rate: NamespaceRateLimit,
    host_rate: HostRateLimit,
    sdk_versions: SdkVersions,
    mask_errors: Property<bool, Namespace>,
    max_message_length: Property<i64, Global>,
    retry_delay_floor: Property<Duration, Namespace>,
    log_all_errors: Property<bool, Namespace>,
    slow_request: Property<Duration, Global>,
    no_stream_authorization: Property<bool, Global>,
}

impl Chain {
    /// Fails if the redirection policy is not known.
    pub fn new(options: Options) -> Result<Self, String> {
        let config = &options.config;
        Ok(Self {
            policy: Policy::new(
                &options.redirection_policy,
                &options.current_cluster,
                config,
            )?,
            concurrency: ConcurrencyLimit::new(config, &options.members),
            namespace_rate: NamespaceRateLimit::new(
                config,
                options.internal,
                &options.members,
                &options.metrics,
            ),
            host_rate: HostRateLimit::new(config, options.members, &options.metrics),
            namespaces: Namespaces::new(options.registry, config),
            sdk_versions: SdkVersions::default(),
            mask_errors: keys::FRONTEND_MASK_INTERNAL_ERROR_DETAILS.get(config),
            max_message_length: keys::MAX_SERVICE_ERROR_MESSAGE_LENGTH.get(config),
            retry_delay_floor: keys::FRONTEND_RESOURCE_EXHAUSTED_RETRY_DELAY_FLOOR.get(config),
            log_all_errors: keys::LOG_ALL_REQ_ERRORS.get(config),
            slow_request: keys::SLOW_REQUEST_LOGGING_THRESHOLD.get(config),
            no_stream_authorization: keys::DISABLE_STREAMING_AUTHORIZER.get(config),
            healthy: AtomicBool::new(false),
            remote: options.remote,
            gate: options.gate,
            metrics: options.metrics,
        })
    }

    /// WorkflowService and OperatorService refuse requests until this is set.
    pub fn set_healthy(&self, healthy: bool) {
        self.healthy.store(healthy, Ordering::Relaxed);
    }

    /// OpenAPI documents consume the host budget without a namespace.
    pub fn allow_openapi(&self, method: &str, metadata: &MetadataMap) -> bool {
        self.host_rate.check_api(method, metadata).is_ok()
    }

    /// Authorizes what a request changes beyond its namespace, as a call without one.
    pub(crate) async fn authorize_cluster_call(
        &self,
        api: &'static str,
        claims: Option<&Claims>,
        request: &(dyn Any + Send + Sync),
    ) -> Result<(), ServiceError> {
        let target = CallTarget {
            api,
            namespace: "",
            nexus_endpoint: "",
            request: Some(request),
        };
        self.gate.authorize(claims, &target).await.map(drop)
    }

    /// The names and versions of clients since the last call, at most 100.
    pub fn take_sdk_versions(&self) -> Vec<(String, String)> {
        self.sdk_versions.take()
    }

    /// Runs a request through the chain. `handler` may be called more than once.
    pub async fn unary<Req, Resp, F, Fut>(
        &self,
        method: &'static str,
        request: Request<Req>,
        handler: F,
    ) -> Result<Response<Resp>, Status>
    where
        Req: ApiRequest + prost::Message + Clone + 'static,
        Resp: prost::Message + Default + 'static,
        F: Fn(Request<Req>) -> Fut + Send + Sync,
        Fut: Future<Output = Result<Response<Resp>, Status>> + Send,
    {
        let (metadata, extensions, mut message) = request.into_parts();
        let target = Typed {
            handler,
            types: PhantomData::<fn(Req) -> Resp>,
        };
        let reply = self
            .run(method, metadata, extensions, &mut message, &target)
            .await?;
        let message = reply
            .message
            .downcast::<Resp>()
            .map_err(|_| Status::internal("unexpected response type"))?;
        Ok(Response::from_parts(
            reply.metadata,
            *message,
            Extensions::default(),
        ))
    }

    /// Starts a stream. There are no limits, and the namespace is not known.
    pub async fn stream<Req, Resp, F, Fut>(
        &self,
        method: &'static str,
        request: Request<Req>,
        handler: F,
    ) -> Result<Response<Resp>, Status>
    where
        F: FnOnce(Request<Req>) -> Fut + Send,
        Fut: Future<Output = Result<Response<Resp>, Status>> + Send,
    {
        let (mut metadata, extensions, message) = request.into_parts();
        if !self.no_stream_authorization.get() {
            let target = CallTarget {
                api: method,
                namespace: "",
                nexus_endpoint: "",
                request: None,
            };
            self.gate
                .check(&mut metadata, certificate(&extensions), &target)
                .await?;
        }
        let operation = telemetry::operation(method, None);
        let metrics = telemetry::request_metrics(&self.metrics, &operation, "");
        SERVICE_REQUESTS.with(&metrics).record(1);
        let scope = metadata.clone();
        let request = Request::from_parts(metadata, extensions, message);
        let result = headers::scope::scope(scope, handler(request)).await;
        result.map_err(|status| {
            let error = ServiceError::from(status);
            telemetry::report(
                &metrics,
                &Failure {
                    request: None,
                    operation: &operation,
                    namespace: "",
                    error: &error,
                    log_all: false,
                },
            );
            error.into()
        })
    }

    async fn run(
        &self,
        method: &'static str,
        metadata: MetadataMap,
        extensions: Extensions,
        request: &mut dyn ApiRequest,
        target: &dyn Invoke,
    ) -> Result<Reply, Status> {
        let mut call = Call {
            method,
            deadline: deadline(&metadata),
            metadata,
            extensions,
            routing_key: routing_key(method, request),
            namespace: Err(ServiceError::internal("namespace was not looked up")),
            claims: None,
        };
        let result = catch_panic(self.admit(&mut call, request, target), Some(&self.metrics)).await;
        result.map_err(|error| self.present(&call, error))
    }

    /// Turns an error into what clients may see.
    fn present(&self, call: &Call, error: ServiceError) -> Status {
        let mut exhausted = None;
        let mut error = match error.kind() {
            ErrorKind::ShardOwnershipLost(_) => {
                ServiceError::unavailable("shard unavailable, please backoff and retry")
            }
            // The restoration of namespaces needs to know which executions cannot be read.
            ErrorKind::DataLoss
                if call.method.strip_prefix(api::ADMIN_SERVICE) != Some("RefreshWorkflowTasks") =>
            {
                ServiceError::unavailable("internal history service error")
            }
            ErrorKind::ResourceExhausted(detail) => {
                exhausted = Some((detail.cause().go_name(), detail.scope().go_name()));
                error
            }
            _ => error,
        };

        let limit = self.max_message_length.get();
        if error.message().len() as i64 > limit {
            let kept = usize::try_from(limit)
                .unwrap_or_default()
                .saturating_sub(TRUNCATED.len());
            let kept = error.message().floor_char_boundary(kept);
            error = error.with_message(format!("{}{TRUNCATED}", &error.message()[..kept]));
        }

        let namespace = call.namespace();
        if matches!(error.code(), Code::Unknown | Code::Internal)
            && !namespace.is_empty()
            && self.mask_errors.value(namespace)
        {
            error = mask(call.method, namespace, &error);
        }

        let mut status = Status::from(error);
        if let Some((cause, scope)) = exhausted {
            let metadata = status.metadata_mut();
            headers::set(metadata, RESOURCE_EXHAUSTED_CAUSE, &cause);
            headers::set(metadata, RESOURCE_EXHAUSTED_SCOPE, &scope);
        }
        status
    }

    /// Checks that do not depend on which cluster answers the request.
    async fn admit(
        &self,
        call: &mut Call,
        request: &mut dyn ApiRequest,
        target: &dyn Invoke,
    ) -> Result<Reply, ServiceError> {
        self.namespaces.fill_in(request).await?;
        call.namespace = self.namespaces.name(call.method, request).await;
        tracing::debug!(
            { log_tags::WORKFLOW_NAMESPACE } = call.namespace(),
            { log_tags::OPERATION } = api::method_name(call.method),
            "Frontend method invoked."
        );

        let claims = self
            .gate
            .check(
                &mut call.metadata,
                certificate(&call.extensions),
                &CallTarget {
                    api: call.method,
                    // As the client sent it; it may not exist.
                    namespace: request.namespace().unwrap_or_default(),
                    nexus_endpoint: "",
                    request: Some(request),
                },
            )
            .await?;
        call.claims = claims;
        default_request_ids(request, &mut call.extensions);
        let request = &*request;

        let (waited, result) = self
            .namespaces
            .wait_for_handover(call.method, call.namespace(), call.deadline)
            .await;
        if let Some(waited) = waited {
            HANDOVER_WAIT_LATENCY
                .with(&self.metrics)
                .record(waited.into());
        }
        if let Err(error) = result {
            // The request does not get to where others are counted.
            let operation = telemetry::operation(call.method, Some(request));
            let metrics = telemetry::request_metrics(&self.metrics, &operation, call.namespace());
            SERVICE_REQUESTS.with(&metrics).record(1);
            self.report(call, request, &metrics, &operation, &error);
            return Err(error);
        }

        // Go also recovers here and does not count these panics.
        catch_panic(self.redirect(call, request, target), None).await
    }

    fn report(
        &self,
        call: &Call,
        request: &dyn ApiRequest,
        metrics: &Handler,
        operation: &str,
        error: &ServiceError,
    ) {
        let namespace = call.namespace();
        telemetry::report(
            metrics,
            &Failure {
                request: Some(request),
                operation,
                namespace,
                error,
                log_all: !namespace.is_empty() && self.log_all_errors.value(namespace),
            },
        );
    }

    /// Answers a request in this cluster.
    async fn serve(
        &self,
        call: &Call,
        request: &dyn ApiRequest,
        target: &dyn Invoke,
    ) -> Result<Reply, ServiceError> {
        let namespace = call.namespace();
        let operation = telemetry::operation(call.method, Some(request));
        let metrics = telemetry::request_metrics(&self.metrics, &operation, namespace);
        SERVICE_REQUESTS.with(&metrics).record(1);
        let start = tokio::time::Instant::now();

        let result = self.limited(call, request, target, &metrics).await;

        if is_operation(call.method) {
            OPERATION_COUNTER
                .with(&metrics)
                .record_with(1, &[tags::task_type("")]);
        }
        match &result {
            Ok(reply) => {
                telemetry::count_actions(&metrics, call.method, request, &*reply.message);
            }
            Err(error) => self.report(call, request, &metrics, &operation, error),
        }
        let latency = start.elapsed().into();
        SERVICE_LATENCY.with(&metrics).record(latency);
        SERVICE_LATENCY_NO_USER_LATENCY
            .with(&metrics)
            .record(latency);

        // Outside of the above, so that metrics see the error without the delay.
        result.map_err(|error| self.with_retry_delay(call, error))
    }

    /// Tells clients that exceed a limit of their namespace when to retry.
    fn with_retry_delay(&self, call: &Call, error: ServiceError) -> ServiceError {
        if error != namespace_rate_exceeded() && error != namespace_concurrency_exceeded() {
            return error;
        }
        let namespace = call.namespace();
        let floor = self.retry_delay_floor.value(namespace);
        if floor <= Duration::ZERO {
            return error;
        }
        let nanos = floor.as_nanos();
        let info = RetryInfo {
            retry_delay: Some(prost_types::Duration {
                seconds: nanos / 1_000_000_000,
                nanos: (nanos % 1_000_000_000) as i32,
            }),
        };
        let mut status = error.status();
        // Last, for clients that only look at the first detail.
        status.details.push(prost_types::Any {
            type_url: "type.googleapis.com/google.rpc.RetryInfo".into(),
            value: prost::Message::encode_to_vec(&info),
        });
        RESOURCE_EXHAUSTED_RETRY_DELAY_FLOOR_COUNTER
            .with(&self.metrics)
            .record_with(
                1,
                &[
                    tags::namespace(namespace),
                    tags::operation(api::method_name(call.method)),
                ],
            );
        ServiceError::from_status(status).unwrap_or(error)
    }

    /// Applies the limits and calls the handler.
    async fn limited(
        &self,
        call: &Call,
        request: &dyn ApiRequest,
        target: &dyn Invoke,
        metrics: &Handler,
    ) -> Result<Reply, ServiceError> {
        let method = call.method;
        let namespace = call.namespace();
        let needs_health =
            method.starts_with(api::WORKFLOW_SERVICE) || method.starts_with(api::OPERATOR_SERVICE);
        if needs_health && !self.healthy.load(Ordering::Relaxed) {
            return Err(ServiceError::unavailable("Frontend is not healthy yet"));
        }
        self.namespaces.check(method, request).await?;
        let _slot = self
            .concurrency
            .enter(method, request, namespace, metrics)?;
        self.namespace_rate
            .check(method, request, namespace, &call.metadata, call.deadline)
            .await?;
        self.host_rate.check(method, request, &call.metadata)?;
        self.sdk_versions.check(&call.metadata)?;

        let mut metadata = call.metadata.clone();
        caller_info(&metadata, namespace, method).apply(&mut metadata);
        let mut extensions = call.extensions.clone();
        extensions.insert(RequestInfo {
            method,
            namespace: namespace.to_owned(),
            routing_key: call.routing_key.clone(),
            deadline: call.deadline,
            metrics: metrics.clone(),
            claims: call.claims.clone(),
        });

        let start = tokio::time::Instant::now();
        let scope = Arc::new(metadata.clone());
        let deadline = call
            .deadline
            .map(|deadline| start + clock::sub(deadline, Utc::now()).to_std());
        let result = headers::scope::with_deadline(deadline, || {
            headers::scope::scope(
                scope,
                backoff::retry(
                    policies::FRONTEND_HANDLER,
                    ServiceError::is_handler_retryable,
                    call.deadline,
                    || target.local(request, metadata.clone(), extensions.clone()),
                ),
            )
        })
        .await;
        let elapsed = Duration::from(start.elapsed());
        if api::metadata(method).polling == Polling::Never && elapsed > self.slow_request.get() {
            tracing::warn!(
                { log_tags::WORKFLOW_ID } = request.workflow_id(),
                duration = elapsed.as_secs_f64(),
                method,
                "Slow gRPC call"
            );
        }
        result
    }
}

/// `google.rpc.RetryInfo`
#[derive(Clone, PartialEq, prost::Message)]
struct RetryInfo {
    #[prost(message, optional, tag = "1")]
    retry_delay: Option<prost_types::Duration>,
}

fn certificate(extensions: &Extensions) -> Option<&[u8]> {
    extensions
        .get::<ClientCertificate>()
        .map(|certificate| &*certificate.0)
}

/// Go validates caller-supplied update IDs before generating a missing one.
/// Keep the fallback separate from the input until that validation has run.
#[derive(Clone, Copy)]
pub(crate) struct GeneratedUpdateId(pub uuid::Uuid);

/// Handler attempts clone the message. Generate IDs once after authorization
/// so a lost reply cannot turn an internal retry into another signal or update.
fn default_request_ids(request: &mut dyn ApiRequest, extensions: &mut Extensions) {
    use temporal_proto::temporal::api::workflowservice::v1 as wf;
    use wf::execute_multi_operation_request::operation::Operation;

    let mut update_id = |request: &wf::UpdateWorkflowExecutionRequest| {
        if request
            .request
            .as_ref()
            .and_then(|r| r.meta.as_ref())
            .is_some_and(|meta| meta.update_id.is_empty())
        {
            extensions.insert(GeneratedUpdateId(uuid::Uuid::new_v4()));
        }
    };

    let message = request as &mut dyn Any;
    let id = if let Some(start) = message.downcast_mut::<wf::StartWorkflowExecutionRequest>() {
        &mut start.request_id
    } else if let Some(signal) =
        message.downcast_mut::<wf::SignalWithStartWorkflowExecutionRequest>()
    {
        &mut signal.request_id
    } else if let Some(update) = message.downcast_ref::<wf::UpdateWorkflowExecutionRequest>() {
        update_id(update);
        return;
    } else if let Some(multi) = message.downcast_mut::<wf::ExecuteMultiOperationRequest>() {
        let [start, update] = multi.operations.as_mut_slice() else {
            return;
        };
        let (Some(Operation::StartWorkflow(start)), Some(Operation::UpdateWorkflow(update))) =
            (&mut start.operation, &update.operation)
        else {
            return;
        };
        update_id(update);
        &mut start.request_id
    } else {
        return;
    };
    if id.is_empty() {
        *id = uuid::Uuid::new_v4().to_string();
    }
}

/// Who the handler works for. The namespace always comes from the request.
fn caller_info(metadata: &MetadataMap, namespace: &str, method: &str) -> CallerInfo {
    let mut caller = CallerInfo::from_metadata(metadata);
    namespace.clone_into(&mut caller.name);
    if !caller_type::ALL.contains(&caller.kind.as_str()) {
        caller.kind = caller_type::API.into();
    }
    if caller.kind == caller_type::API || caller.kind == caller_type::OPERATOR {
        api::method_name(method).clone_into(&mut caller.origin);
    }
    caller
}

/// Replaces the message of an unexpected error with a hash that can be found in the log.
fn mask(method: &str, namespace: &str, error: &ServiceError) -> ServiceError {
    // Go hashes the error after it became a status.
    let original = format!(
        "rpc error: code = {} desc = {}",
        code_name(error.code()),
        error.message()
    );
    let hash = format!("{:08x}", farm::fingerprint32(original.as_bytes()));
    tracing::error!(
        { log_tags::OPERATION } = telemetry::operation(method, None),
        { log_tags::WORKFLOW_NAMESPACE } = namespace,
        hash,
        grpc_code = code_name(error.code()),
        { log_tags::ERROR } = original,
        "masked service failures"
    );
    let kind = if error.code() == Code::Unknown {
        ErrorKind::Unknown
    } else {
        ErrorKind::Internal
    };
    ServiceError::new(kind, format!("something went wrong, please retry ({hash})"))
}

/// Turns a panic into an error, and counts it if there are metrics.
async fn catch_panic<T>(
    future: impl Future<Output = Result<T, ServiceError>>,
    metrics: Option<&Handler>,
) -> Result<T, ServiceError> {
    let panic = match AssertUnwindSafe(future).catch_unwind().await {
        Ok(result) => return result,
        Err(panic) => panic,
    };
    let text = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown");
    // The panic hook has the stack trace.
    let error = ServiceError::internal(format!("panic: {text}"));
    tracing::error!({ log_tags::ERROR } = %error, "Panic is captured");
    if let Some(metrics) = metrics {
        SERVICE_PANIC.with(metrics).record(1);
    }
    Err(error)
}

/// When the client stops waiting, from the header `grpc-timeout`.
fn deadline(metadata: &MetadataMap) -> Option<DateTime<Utc>> {
    let value = headers::get(metadata, "grpc-timeout");
    let (digits, unit) = value.split_at_checked(value.len().checked_sub(1)?)?;
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count: i64 = digits.parse().ok()?;
    let unit = match unit {
        "H" => Duration::HOUR,
        "M" => Duration::MINUTE,
        "S" => Duration::SECOND,
        "m" => Duration::MILLISECOND,
        "u" => Duration::MICROSECOND,
        "n" => Duration::NANOSECOND,
        _ => return None,
    };
    let timeout = Duration::from_nanos(unit.as_nanos().saturating_mul(count));
    Some(clock::add(Utc::now(), timeout))
}

/// A handler together with the types of its messages.
struct Typed<F, Req, Resp> {
    handler: F,
    types: PhantomData<fn(Req) -> Resp>,
}

impl<F, Req: Clone + 'static, Resp> Typed<F, Req, Resp> {
    fn message(request: &dyn ApiRequest) -> Result<Req, ServiceError> {
        telemetry::downcast::<Req>(request)
            .cloned()
            .ok_or_else(|| ServiceError::internal("unexpected request type"))
    }

    fn reply(response: Response<Resp>) -> Reply
    where
        Resp: Send + Sync + 'static,
    {
        let (metadata, message, _) = response.into_parts();
        Reply {
            message: Box::new(message),
            metadata,
        }
    }
}

#[async_trait]
impl<F, Fut, Req, Resp> Invoke for Typed<F, Req, Resp>
where
    Req: prost::Message + Clone + 'static,
    Resp: prost::Message + Default + 'static,
    F: Fn(Request<Req>) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Response<Resp>, Status>> + Send,
{
    async fn local(
        &self,
        request: &dyn ApiRequest,
        metadata: MetadataMap,
        extensions: Extensions,
    ) -> Result<Reply, ServiceError> {
        let message = Self::message(request)?;
        let request = Request::from_parts(metadata, extensions, message);
        Ok(Self::reply((self.handler)(request).await?))
    }

    async fn remote(
        &self,
        channel: Connection,
        method: &'static str,
        request: &dyn ApiRequest,
        metadata: MetadataMap,
        timeout: Option<std::time::Duration>,
    ) -> Result<Reply, ServiceError> {
        let message = Self::message(request)?;
        let mut request = Request::from_parts(metadata, Extensions::default(), message);
        if let Some(timeout) = timeout {
            request.set_timeout(timeout);
        }
        let mut client = Grpc::new(channel)
            .max_decoding_message_size(MAX_REMOTE_MESSAGE_SIZE)
            .max_encoding_message_size(usize::MAX);
        client
            .ready()
            .await
            .map_err(|e| ServiceError::unavailable(e.to_string()))?;
        let codec = ProstCodec::<Req, Resp>::default();
        let mut response = client
            .unary(request, PathAndQuery::from_static(method), codec)
            .await?;
        // Go does not pass these on either.
        response.metadata_mut().clear();
        Ok(Self::reply(response))
    }
}

/// Runs all requests of a gRPC service through the chain before they get to `handler`.
pub struct Intercepted<T> {
    chain: Arc<Chain>,
    handler: Arc<T>,
}

impl<T> Intercepted<T> {
    pub fn new(chain: Arc<Chain>, handler: Arc<T>) -> Self {
        Self { chain, handler }
    }
}

#[allow(clippy::all, deprecated)]
mod services {
    use super::Intercepted;

    include!(concat!(env!("OUT_DIR"), "/services.rs"));
}

#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
