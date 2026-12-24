//! Errors that services exchange, as gRPC statuses with typed details (`serviceerror` in
//! `go.temporal.io/api` and in `common/`).
//!
//! A [`ServiceError`] made from a received status turns into the same status again, so forwarding
//! an error does not lose details this version does not know.

use std::fmt;

use prost::{Message, Name};
use prost_types::Any;
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        enums::v1::{NamespaceState, ResourceExhaustedCause, ResourceExhaustedScope},
        errordetails::v1 as api,
        failure::v1::{Failure, MultiOperationExecutionAborted},
    },
    server::api::errordetails::v1 as server,
};
use tonic::Code;

use crate::enums::GoEnum;

/// `google.rpc.Status`, the content of the `grpc-status-details-bin` trailer.
#[derive(Clone, PartialEq, Message)]
pub struct RpcStatus {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
    #[prost(message, repeated, tag = "3")]
    pub details: Vec<Any>,
}

/// An error of a Temporal service. `Display` prints the message only, like Go's `Error()`.
#[derive(Clone, PartialEq)]
pub struct ServiceError(Box<Inner>);

#[derive(Clone, PartialEq)]
struct Inner {
    message: String,
    kind: ErrorKind,
    received: Option<RpcStatus>,
}

fn is<M: Name>(type_name: &str) -> bool {
    type_name
        .strip_prefix(M::PACKAGE)
        .and_then(|rest| rest.strip_prefix('.'))
        == Some(M::NAME)
}

fn pack<M: Name>(detail: &M) -> Vec<Any> {
    // Encoding into a vector cannot run out of space.
    Any::from_msg(detail).into_iter().collect()
}

macro_rules! kinds {
    (
        plain { $($plain:ident $plain_new:ident,)* }
        empty { $($empty:ident: $empty_code:ident $empty_type:ty,)* }
        data { $($data:ident: $data_code:ident $data_type:ty,)* }
    ) => {
        /// What went wrong, with the detail message for kinds that have one.
        // Always behind the box of `ServiceError`.
        #[allow(clippy::large_enum_variant)]
        #[derive(Clone, Debug, PartialEq)]
        pub enum ErrorKind {
            $($plain,)*
            $($empty,)*
            $($data($data_type),)*
            /// The error of each operation, `None` for those that succeeded.
            MultiOperationExecution(Vec<Option<ServiceError>>),
            /// Errors without a service error type; the code is `Unknown`.
            Unknown,
            /// A received status with a code that has no service error.
            Grpc(Code),
        }

        impl ErrorKind {
            pub fn code(&self) -> Code {
                match self {
                    $(Self::$plain => Code::$plain,)*
                    $(Self::$empty => Code::$empty_code,)*
                    $(Self::$data(_) => Code::$data_code,)*
                    // The first error that did not merely follow from another one.
                    Self::MultiOperationExecution(errors) => errors
                        .iter()
                        .flatten()
                        .filter(|e| !matches!(e.kind(), Self::MultiOperationAborted))
                        .map(|e| e.code())
                        .find(|code| *code != Code::Ok)
                        .unwrap_or(Code::Aborted),
                    Self::Unknown => Code::Unknown,
                    Self::Grpc(code) => *code,
                }
            }

            fn details(&self) -> Vec<Any> {
                match self {
                    $(Self::$plain => Vec::new(),)*
                    $(Self::$empty => pack(&<$empty_type>::default()),)*
                    $(Self::$data(detail) => pack(detail),)*
                    Self::MultiOperationExecution(errors) => pack(&operation_statuses(errors)),
                    Self::Unknown | Self::Grpc(_) => Vec::new(),
                }
            }

            fn from_detail(code: Code, detail: &Any, origin: Origin) -> Option<Self> {
                let name = detail.type_url.rsplit('/').next()?;
                if origin == Origin::Operation && name.starts_with("temporal.server.") {
                    return None;
                }
                let bytes = detail.value.as_slice();
                if is::<api::MultiOperationExecutionFailure>(name) {
                    let failure = api::MultiOperationExecutionFailure::decode(bytes).ok()?;
                    return Some(Self::MultiOperationExecution(operation_errors(failure)));
                }
                $(if code == Code::$empty_code && is::<$empty_type>(name) {
                    return <$empty_type>::decode(bytes).ok().map(|_| Self::$empty);
                })*
                $(if code == Code::$data_code && is::<$data_type>(name) {
                    return <$data_type>::decode(bytes).ok().map(Self::$data);
                })*
                None
            }

            /// The kind for a code whose detail is missing or not understood.
            fn from_code(code: Code) -> Self {
                match code {
                    $(Code::$plain => Self::$plain,)*
                    Code::NotFound => Self::NotFound(Default::default()),
                    Code::ResourceExhausted => Self::ResourceExhausted(Default::default()),
                    Code::PermissionDenied => Self::PermissionDenied(Default::default()),
                    Code::Unknown => Self::Unknown,
                    Code::Ok | Code::OutOfRange | Code::Unauthenticated => Self::Grpc(code),
                }
            }
        }

        impl ServiceError {
            $(pub fn $plain_new(message: impl Into<String>) -> Self {
                Self::new(ErrorKind::$plain, message)
            })*
        }
    };
}

kinds! {
    plain {
        Aborted aborted,
        AlreadyExists already_exists,
        Cancelled cancelled,
        DataLoss data_loss,
        DeadlineExceeded deadline_exceeded,
        FailedPrecondition failed_precondition,
        Internal internal,
        InvalidArgument invalid_argument,
        Unavailable unavailable,
        Unimplemented unimplemented,
    }
    empty {
        CancellationAlreadyRequested: AlreadyExists api::CancellationAlreadyRequestedFailure,
        NamespaceAlreadyExists: AlreadyExists api::NamespaceAlreadyExistsFailure,
        WorkflowNotReady: FailedPrecondition api::WorkflowNotReadyFailure,
        WorkflowTaskCompletionBufferLost: Aborted api::WorkflowTaskCompletionBufferLostFailure,
        MultiOperationAborted: Aborted MultiOperationExecutionAborted,
        TaskAlreadyStarted: AlreadyExists server::TaskAlreadyStartedFailure,
        StalePartitionCounts: Aborted server::StalePartitionCountsFailure,
        StickyWorkerUnavailable: Unavailable server::StickyWorkerUnavailableFailure,
        ObsoleteDispatchBuildId: FailedPrecondition server::ObsoleteDispatchBuildIdFailure,
        ObsoleteMatchingTask: FailedPrecondition server::ObsoleteMatchingTaskFailure,
        ActivityStartDuringTransition: FailedPrecondition
            server::ActivityStartDuringTransitionFailure,
        FlowControlBlocked: FailedPrecondition server::FlowControlBlockedFailure,
    }
    data {
        ActivityExecutionAlreadyStarted: AlreadyExists api::ActivityExecutionAlreadyStartedFailure,
        NexusOperationExecutionAlreadyStarted: AlreadyExists
            api::NexusOperationExecutionAlreadyStartedFailure,
        WorkflowExecutionAlreadyStarted: AlreadyExists api::WorkflowExecutionAlreadyStartedFailure,
        ClientVersionNotSupported: FailedPrecondition api::ClientVersionNotSupportedFailure,
        ServerVersionNotSupported: FailedPrecondition api::ServerVersionNotSupportedFailure,
        NamespaceInvalidState: FailedPrecondition api::NamespaceInvalidStateFailure,
        NamespaceNotActive: FailedPrecondition api::NamespaceNotActiveFailure,
        NamespaceNotFound: NotFound api::NamespaceNotFoundFailure,
        NotFound: NotFound api::NotFoundFailure,
        NamespaceUnavailable: Unavailable api::NamespaceUnavailableFailure,
        NewerBuildExists: OutOfRange api::NewerBuildExistsFailure,
        PermissionDenied: PermissionDenied api::PermissionDeniedFailure,
        QueryFailed: InvalidArgument api::QueryFailedFailure,
        ResourceExhausted: ResourceExhausted api::ResourceExhaustedFailure,
        SystemWorkflow: Internal api::SystemWorkflowFailure,
        CurrentBranchChanged: InvalidArgument server::CurrentBranchChangedFailure,
        ShardOwnershipLost: Aborted server::ShardOwnershipLostFailure,
        RetryReplication: Aborted server::RetryReplicationFailure,
        SyncState: Aborted server::SyncStateFailure,
    }
}

/// Where a status comes from: details of internal services are not looked for in the statuses of
/// single operations.
#[derive(Clone, Copy, PartialEq)]
enum Origin {
    Call,
    Operation,
}

fn operation_statuses(errors: &[Option<ServiceError>]) -> api::MultiOperationExecutionFailure {
    let status = |error: &Option<ServiceError>| {
        let status = error.as_ref().map(ServiceError::status).unwrap_or_default();
        api::multi_operation_execution_failure::OperationStatus {
            code: status.code,
            message: status.message,
            details: status.details,
        }
    };
    api::MultiOperationExecutionFailure {
        statuses: errors.iter().map(status).collect(),
    }
}

fn operation_errors(failure: api::MultiOperationExecutionFailure) -> Vec<Option<ServiceError>> {
    let error = |s: api::multi_operation_execution_failure::OperationStatus| {
        let status = RpcStatus {
            code: s.code,
            message: s.message,
            details: s.details,
        };
        ServiceError::decode(status, Origin::Operation)
    };
    failure.statuses.into_iter().map(error).collect()
}

fn system_workflow_message(detail: &api::SystemWorkflowFailure) -> String {
    let execution = detail.workflow_execution.clone().unwrap_or_default();
    format!(
        "System Workflow with WorkflowId {} and RunId {} returned an error: {}",
        execution.workflow_id, execution.run_id, detail.workflow_error
    )
}

fn namespace_unavailable_message(namespace: &str) -> String {
    format!(
        "Namespace unavailable: {}.",
        crate::go::strconv::quote(namespace)
    )
}

impl ServiceError {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self(Box::new(Inner {
            message: message.into(),
            kind,
            received: None,
        }))
    }

    pub fn unknown(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Unknown, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::NotFound(Default::default()), message)
    }

    pub fn permission_denied(message: impl Into<String>, reason: impl Into<String>) -> Self {
        let reason = reason.into();
        let kind = ErrorKind::PermissionDenied(api::PermissionDeniedFailure { reason });
        Self::new(kind, message)
    }

    pub fn resource_exhausted(
        cause: ResourceExhaustedCause,
        scope: ResourceExhaustedScope,
        message: impl Into<String>,
    ) -> Self {
        let detail = api::ResourceExhaustedFailure {
            cause: cause.into(),
            scope: scope.into(),
        };
        Self::new(ErrorKind::ResourceExhausted(detail), message)
    }

    pub fn query_failed(message: impl Into<String>, failure: Option<Failure>) -> Self {
        let kind = ErrorKind::QueryFailed(api::QueryFailedFailure { failure });
        Self::new(kind, message)
    }

    pub fn multi_operation_execution(
        message: impl Into<String>,
        errors: Vec<Option<Self>>,
    ) -> Self {
        Self::new(ErrorKind::MultiOperationExecution(errors), message)
    }

    pub fn multi_operation_aborted(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::MultiOperationAborted, message)
    }

    pub fn workflow_not_ready(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::WorkflowNotReady, message)
    }

    pub fn namespace_already_exists(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::NamespaceAlreadyExists, message)
    }

    pub fn namespace_not_found(namespace: impl Into<String>) -> Self {
        let namespace = namespace.into();
        let message = format!("Namespace {namespace} is not found.");
        let kind = ErrorKind::NamespaceNotFound(api::NamespaceNotFoundFailure { namespace });
        Self::new(kind, message)
    }

    pub fn namespace_unavailable(namespace: impl Into<String>) -> Self {
        let namespace = namespace.into();
        let message = namespace_unavailable_message(&namespace);
        let kind = ErrorKind::NamespaceUnavailable(api::NamespaceUnavailableFailure { namespace });
        Self::new(kind, message)
    }

    pub fn namespace_not_active(namespace: &str, current: &str, active: &str) -> Self {
        let detail = api::NamespaceNotActiveFailure {
            namespace: namespace.to_owned(),
            current_cluster: current.to_owned(),
            active_cluster: active.to_owned(),
        };
        let message = format!(
            "Namespace: {namespace} is active in cluster: {active}, while current cluster \
             {current} is a standby cluster."
        );
        Self::new(ErrorKind::NamespaceNotActive(detail), message)
    }

    pub fn namespace_invalid_state(
        namespace: &str,
        state: NamespaceState,
        allowed: &[NamespaceState],
    ) -> Self {
        let names: Vec<_> = allowed.iter().map(|s| s.go_name()).collect();
        let message = format!(
            "Namespace has invalid state: {}. Must be {}.",
            state.go_name(),
            names.join(" or ")
        );
        let detail = api::NamespaceInvalidStateFailure {
            namespace: namespace.to_owned(),
            state: state.into(),
            allowed_states: allowed.iter().map(|s| (*s).into()).collect(),
        };
        Self::new(ErrorKind::NamespaceInvalidState(detail), message)
    }

    pub fn client_version_not_supported(version: &str, name: &str, supported: &str) -> Self {
        let detail = api::ClientVersionNotSupportedFailure {
            client_version: version.to_owned(),
            client_name: name.to_owned(),
            supported_versions: supported.to_owned(),
        };
        let message = format!(
            "Client version {version} is not supported. Server supports {name} versions: \
             {supported}"
        );
        Self::new(ErrorKind::ClientVersionNotSupported(detail), message)
    }

    pub fn server_version_not_supported(version: &str, supported: &str) -> Self {
        let detail = api::ServerVersionNotSupportedFailure {
            server_version: version.to_owned(),
            client_supported_server_versions: supported.to_owned(),
        };
        let message = format!(
            "Server version {version} is not supported. Client supports server versions: \
             {supported}"
        );
        Self::new(ErrorKind::ServerVersionNotSupported(detail), message)
    }

    pub fn newer_build_exists(default_build_id: impl Into<String>) -> Self {
        let default_build_id = default_build_id.into();
        let message = format!(
            "Task queue has a newer compatible build: {}",
            crate::go::strconv::quote(&default_build_id)
        );
        let detail = api::NewerBuildExistsFailure { default_build_id };
        Self::new(ErrorKind::NewerBuildExists(detail), message)
    }

    pub fn system_workflow(execution: WorkflowExecution, error: impl fmt::Display) -> Self {
        let detail = api::SystemWorkflowFailure {
            workflow_execution: Some(execution),
            workflow_error: error.to_string(),
        };
        let message = system_workflow_message(&detail);
        Self::new(ErrorKind::SystemWorkflow(detail), message)
    }

    pub fn workflow_execution_already_started(
        message: impl Into<String>,
        detail: api::WorkflowExecutionAlreadyStartedFailure,
    ) -> Self {
        Self::new(ErrorKind::WorkflowExecutionAlreadyStarted(detail), message)
    }

    pub fn current_branch_changed(detail: server::CurrentBranchChangedFailure) -> Self {
        Self::new(
            ErrorKind::CurrentBranchChanged(detail),
            "Current and request branch tokens, or current and request versioned transitions, \
             don't match.",
        )
    }

    pub fn task_already_started(task_type: &str) -> Self {
        Self::new(
            ErrorKind::TaskAlreadyStarted,
            format!("{task_type} task already started."),
        )
    }

    pub fn shard_ownership_lost(owner_host: &str, current_host: &str) -> Self {
        let detail = server::ShardOwnershipLostFailure {
            owner_host: owner_host.to_owned(),
            current_host: current_host.to_owned(),
        };
        let message = format!("Shard is owned by:{owner_host} but not by {current_host}");
        Self::new(ErrorKind::ShardOwnershipLost(detail), message)
    }

    pub fn sticky_worker_unavailable() -> Self {
        Self::new(
            ErrorKind::StickyWorkerUnavailable,
            "sticky worker unavailable, please use original task queue.",
        )
    }

    pub fn activity_start_during_transition() -> Self {
        Self::new(
            ErrorKind::ActivityStartDuringTransition,
            "activity start attempted during deployment transition",
        )
    }

    pub fn flow_control_blocked() -> Self {
        Self::new(ErrorKind::FlowControlBlocked, "blocked")
    }

    /// `common.ErrNamespaceHandover`.
    pub fn namespace_handover() -> Self {
        Self::unavailable(NAMESPACE_HANDOVER)
    }

    pub fn kind(&self) -> &ErrorKind {
        &self.0.kind
    }

    pub fn message(&self) -> &str {
        &self.0.message
    }

    pub fn code(&self) -> Code {
        self.0.kind.code()
    }

    /// Replaces the message and keeps code and details, as wrapping with `%w` does in Go.
    pub fn with_message(&self, message: impl Into<String>) -> Self {
        let message = message.into();
        let mut wrapped = self.clone();
        if let Some(received) = &mut wrapped.0.received {
            received.message.clone_from(&message);
        }
        wrapped.0.message = message;
        wrapped
    }

    /// The status to send: the received one, if this error came from another service.
    pub fn status(&self) -> RpcStatus {
        match (&self.0.received, &self.0.kind) {
            // Go builds this one again from its operations.
            (Some(status), kind) if !matches!(kind, ErrorKind::MultiOperationExecution(_)) => {
                status.clone()
            }
            (_, kind) => RpcStatus {
                code: kind.code().into(),
                message: self.0.message.clone(),
                details: kind.details(),
            },
        }
    }

    /// The error of a received status; `None` if its code is `OK`.
    pub fn from_status(status: RpcStatus) -> Option<Self> {
        Self::decode(status, Origin::Call)
    }

    fn decode(status: RpcStatus, origin: Origin) -> Option<Self> {
        let code = Code::from(status.code);
        if code == Code::Ok {
            return None;
        }
        let kind = status
            .details
            .first()
            .and_then(|detail| ErrorKind::from_detail(code, detail, origin))
            .unwrap_or_else(|| ErrorKind::from_code(code));
        let message = match &kind {
            ErrorKind::Grpc(code) => format!(
                "rpc error: code = {} desc = {}",
                code_name(*code),
                status.message
            ),
            ErrorKind::SystemWorkflow(detail) => system_workflow_message(detail),
            ErrorKind::NamespaceUnavailable(detail) if status.message.is_empty() => {
                namespace_unavailable_message(&detail.namespace)
            }
            _ => status.message.clone(),
        };
        // Go keeps only the message of an unknown error.
        let received = (kind != ErrorKind::Unknown).then_some(status);
        Some(Self(Box::new(Inner {
            message,
            kind,
            received,
        })))
    }

    /// `common.IsPersistenceTransientError`.
    pub fn is_persistence_transient(&self) -> bool {
        matches!(
            self.kind(),
            ErrorKind::Unavailable | ErrorKind::ResourceExhausted(_)
        )
    }

    /// The name of the error's type in Go, as `util.ErrorType` returns it.
    pub fn type_name(&self) -> String {
        /// Takes the leading identifier, which is the name of the variant in derived `Debug` output.
        struct Variant(String);

        impl fmt::Write for Variant {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                for c in s.chars() {
                    if !c.is_ascii_alphanumeric() {
                        return Err(fmt::Error);
                    }
                    self.0.push(c);
                }
                Ok(())
            }
        }

        match self.kind() {
            ErrorKind::Unknown => "errors.errorString".into(),
            ErrorKind::Grpc(_) => "status.Error".into(),
            ErrorKind::Cancelled => "serviceerror.Canceled".into(),
            kind => {
                let mut name = Variant(String::new());
                // The error only means that the name is complete.
                let _ = fmt::write(&mut name, format_args!("{kind:?}"));
                format!("serviceerror.{}", name.0)
            }
        }
    }

    /// `common.IsServiceTransientError`.
    pub fn is_service_transient(&self) -> bool {
        !matches!(
            self.kind(),
            ErrorKind::NotFound(_)
                | ErrorKind::NamespaceNotFound(_)
                | ErrorKind::InvalidArgument
                | ErrorKind::NamespaceNotActive(_)
                | ErrorKind::WorkflowExecutionAlreadyStarted(_)
                | ErrorKind::DeadlineExceeded
                | ErrorKind::Cancelled
        )
    }

    /// `common.IsServiceHandlerRetryableError`.
    pub fn is_handler_retryable(&self) -> bool {
        if self.is_namespace_handover() {
            return false;
        }
        match self.kind() {
            ErrorKind::Internal | ErrorKind::Unavailable => true,
            ErrorKind::MultiOperationExecution(errors) => {
                errors.iter().flatten().any(Self::is_handler_retryable)
            }
            _ => false,
        }
    }

    /// `common.IsServiceClientTransientError`.
    pub fn is_client_transient(&self) -> bool {
        self.is_handler_retryable()
            || self.is_system_resource_exhausted()
            || matches!(
                self.kind(),
                ErrorKind::ShardOwnershipLost(_) | ErrorKind::StalePartitionCounts
            )
    }

    pub fn is_namespace_handover(&self) -> bool {
        self.message() == NAMESPACE_HANDOVER
    }

    pub fn is_resource_exhausted(&self) -> bool {
        matches!(self.kind(), ErrorKind::ResourceExhausted(_))
    }

    pub fn is_system_resource_exhausted(&self) -> bool {
        matches!(self.kind(), ErrorKind::ResourceExhausted(detail)
            if detail.scope() == ResourceExhaustedScope::System)
    }

    /// Whether the error is not the fault of the server, for metrics and logs of requests.
    pub fn is_expected(&self) -> bool {
        match self.kind() {
            ErrorKind::ResourceExhausted(detail) => {
                detail.scope() == ResourceExhaustedScope::Namespace
            }
            ErrorKind::StickyWorkerUnavailable
            | ErrorKind::RetryReplication(_)
            | ErrorKind::StalePartitionCounts
            | ErrorKind::SyncState(_) => true,
            // The other types that Go lists have one of these codes.
            _ => matches!(
                self.code(),
                Code::Cancelled
                    | Code::InvalidArgument
                    | Code::NotFound
                    | Code::AlreadyExists
                    | Code::PermissionDenied
                    | Code::FailedPrecondition
                    | Code::OutOfRange
                    | Code::Unauthenticated
            ),
        }
    }

    /// The name of the error's type in Go.
    pub fn type_name(&self) -> String {
        /// Takes the leading identifier, which is the name of the variant in derived `Debug` output.
        struct Variant(String);

        impl fmt::Write for Variant {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                for c in s.chars() {
                    if !c.is_ascii_alphanumeric() {
                        return Err(fmt::Error);
                    }
                    self.0.push(c);
                }
                Ok(())
            }
        }

        match self.kind() {
            ErrorKind::Unknown => "errors.errorString".into(),
            ErrorKind::Grpc(_) => "status.Error".into(),
            ErrorKind::Cancelled => "serviceerror.Canceled".into(),
            kind => {
                let mut name = Variant("serviceerror.".into());
                // The error only means that the name is complete.
                let _ = fmt::Write::write_fmt(&mut name, format_args!("{kind:?}"));
                name.0
            }
        }
    }

    /// `common.ErrorHash`: identifies a message in logs and metrics.
    pub fn hash(&self) -> String {
        format!(
            "{:08x}",
            crate::farm::fingerprint32(self.message().as_bytes())
        )
    }
}

const NAMESPACE_HANDOVER: &str = "Namespace replication in Handover state.";

/// `common.IsRetryableRPCError`: codes that may succeed when the call is repeated.
pub fn is_retryable_code(code: Code) -> bool {
    matches!(
        code,
        Code::Cancelled
            | Code::Unknown
            | Code::Unavailable
            | Code::DeadlineExceeded
            | Code::ResourceExhausted
            | Code::Aborted
            | Code::Internal
    )
}

/// Name of a code as grpc-go prints it.
pub fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "Canceled",
        Code::Unknown => "Unknown",
        Code::InvalidArgument => "InvalidArgument",
        Code::DeadlineExceeded => "DeadlineExceeded",
        Code::NotFound => "NotFound",
        Code::AlreadyExists => "AlreadyExists",
        Code::PermissionDenied => "PermissionDenied",
        Code::ResourceExhausted => "ResourceExhausted",
        Code::FailedPrecondition => "FailedPrecondition",
        Code::Aborted => "Aborted",
        Code::OutOfRange => "OutOfRange",
        Code::Unimplemented => "Unimplemented",
        Code::Internal => "Internal",
        Code::Unavailable => "Unavailable",
        Code::DataLoss => "DataLoss",
        Code::Unauthenticated => "Unauthenticated",
    }
}

impl fmt::Display for ServiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl fmt::Debug for ServiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ServiceError")
            .field(self.kind())
            .field(&self.message())
            .finish()
    }
}

impl std::error::Error for ServiceError {}

impl From<tonic::Status> for ServiceError {
    /// A status with code `OK` is not an error; it becomes `Unknown`.
    fn from(status: tonic::Status) -> Self {
        // As in grpc-go, code and message come from the status itself if the details are unusable.
        let details = RpcStatus::decode(status.details())
            .map(|s| s.details)
            .unwrap_or_default();
        let decoded = RpcStatus {
            code: status.code().into(),
            message: status.message().to_owned(),
            details,
        };
        Self::from_status(decoded).unwrap_or_else(|| Self::unknown(status.message()))
    }
}

impl From<ServiceError> for tonic::Status {
    fn from(error: ServiceError) -> Self {
        let status = error.status();
        let code = Code::from(status.code);
        if status.details.is_empty() {
            return tonic::Status::new(code, status.message);
        }
        let details = status.encode_to_vec().into();
        tonic::Status::with_details(code, status.message, details)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn over_the_wire(error: &ServiceError) -> ServiceError {
        tonic::Status::from(error.clone()).into()
    }

    #[test]
    fn details_survive_a_call() {
        let errors = [
            ServiceError::invalid_argument("bad"),
            ServiceError::not_found("no such workflow"),
            ServiceError::namespace_not_active("ns", "a", "b"),
            ServiceError::namespace_unavailable("ns"),
            ServiceError::shard_ownership_lost("h1", "h2"),
            ServiceError::sticky_worker_unavailable(),
            ServiceError::newer_build_exists("1.0"),
            ServiceError::resource_exhausted(
                ResourceExhaustedCause::RpsLimit,
                ResourceExhaustedScope::System,
                "slow down",
            ),
            ServiceError::system_workflow(WorkflowExecution::default(), "boom"),
        ];
        for error in errors {
            let received = over_the_wire(&error);
            assert_eq!(received.kind(), error.kind());
            assert_eq!(received.message(), error.message());
            assert_eq!(over_the_wire(&received), received);
        }
    }

    #[test]
    fn multi_operation_takes_the_first_real_code() {
        let error = ServiceError::multi_operation_execution(
            "failed",
            vec![
                Some(ServiceError::multi_operation_aborted("aborted")),
                None,
                Some(ServiceError::not_found("missing")),
            ],
        );
        assert_eq!(error.code(), Code::NotFound);
        let ErrorKind::MultiOperationExecution(errors) = over_the_wire(&error).kind().clone()
        else {
            panic!("other kind");
        };
        assert_eq!(errors[0].as_ref().map(|e| e.code()), Some(Code::Aborted));
        assert_eq!(errors[1], None);
        assert_eq!(errors[2].as_ref().map(|e| e.message()), Some("missing"));
    }

    #[test]
    fn unknown_details_are_forwarded() {
        let status = RpcStatus {
            code: Code::Aborted.into(),
            message: "later version".into(),
            details: vec![Any {
                type_url: "type.googleapis.com/temporal.api.errordetails.v9.New".into(),
                value: vec![1, 2, 3],
            }],
        };
        let error = ServiceError::from_status(status.clone()).unwrap();
        assert_eq!(error.kind(), &ErrorKind::Aborted);
        assert_eq!(error.status(), status);
    }

    #[test]
    fn codes_without_an_error_type() {
        let error = ServiceError::from(tonic::Status::unauthenticated("who"));
        assert_eq!(
            error.to_string(),
            "rpc error: code = Unauthenticated desc = who"
        );
        assert_eq!(tonic::Status::from(error).message(), "who");
    }

    #[test]
    fn classification() {
        assert!(!ServiceError::namespace_handover().is_client_transient());
        assert!(ServiceError::unavailable("x").is_client_transient());
        assert!(!ServiceError::cancelled("x").is_service_transient());
        assert!(ServiceError::shard_ownership_lost("", "").is_client_transient());
        for (error, name) in [
            (ServiceError::unknown("x"), "errors.errorString"),
            (ServiceError::cancelled("x"), "serviceerror.Canceled"),
            (ServiceError::not_found("x"), "serviceerror.NotFound"),
            (ServiceError::unavailable("x"), "serviceerror.Unavailable"),
        ] {
            assert_eq!(error.type_name(), name);
        }
    }
}
