//! Access to the request fields that interceptors need, for requests of any type.

use std::any::Any;

use crate::routing::{RoutingKey, RoutingStrategy};

/// A request of WorkflowService, OperatorService or AdminService. Methods return `None` if the
/// message has no such field, which corresponds to a failed interface assertion in Go.
///
/// Use `(request as &dyn Any).downcast_ref()` to get at a specific type.
pub trait ApiRequest: Any + Send + Sync {
    fn namespace(&self) -> Option<&str> {
        None
    }
    fn namespace_mut(&mut self) -> Option<&mut String> {
        None
    }
    fn namespace_id(&self) -> Option<&str> {
        None
    }
    fn workflow_id(&self) -> Option<&str> {
        None
    }
    fn task_token(&self) -> Option<&[u8]> {
        None
    }
    /// The key named by the `temporal-resource-id` annotation of the method; the default key if there
    /// is no annotation.
    fn annotated_routing_key(&self) -> RoutingKey {
        RoutingKey::default()
    }
}

#[allow(clippy::all, deprecated)]
mod generated {
    use super::{ApiRequest, RoutingKey, RoutingStrategy};

    include!(concat!(env!("OUT_DIR"), "/requests.rs"));
}

/// Full names of all methods of the three services.
pub static METHODS: &[&str] = include!(concat!(env!("OUT_DIR"), "/methods.rs"));

#[cfg(test)]
mod tests {
    use temporal_common::api;
    use temporal_proto::temporal::api::workflowservice::v1::{
        GetSystemInfoRequest, RespondWorkflowTaskCompletedRequest,
    };
    use temporal_proto::temporal::server::api::adminservice::v1::DeleteWorkflowExecutionRequest;

    use super::*;

    #[test]
    fn exposes_fields_of_requests() {
        let mut request = RespondWorkflowTaskCompletedRequest {
            task_token: b"token".as_slice().into(),
            ..Default::default()
        };
        *request.namespace_mut().unwrap() = "ns".into();
        assert_eq!(request.namespace(), Some("ns"));
        assert_eq!(request.task_token(), Some(b"token".as_slice()));
        assert_eq!(request.namespace_id(), None);

        assert_eq!(GetSystemInfoRequest::default().namespace(), None);
        let by_id = DeleteWorkflowExecutionRequest {
            namespace_id: "id".into(),
            ..Default::default()
        };
        assert_eq!(by_id.namespace_id(), Some("id"));
    }

    #[test]
    fn lists_methods() {
        assert_eq!(METHODS.len(), 123 + 15 + 52);
        assert!(
            METHODS.contains(&"/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo")
        );
    }

    #[test]
    fn knows_the_metadata_of_every_method() {
        for method in METHODS {
            assert_ne!(api::metadata(method).scope, api::Scope::Unknown, "{method}");
        }
    }
}
